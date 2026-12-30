import { at, call, ApiError } from './api.ts';
import { duration, full } from './format.ts';

/**
 * The playground is not a simulation. This tab publishes to a real topic and joins a real consumer
 * group over the HTTP API; the brokers cannot tell it from any other client.
 */
export const TOPIC = 'playground', GROUP = 'playground-workers';
export const ACK_MS = 8000, SESSION_MS = 5000, ATTEMPTS = 3, BACKOFF_MS = 1000;
export type Doing = 'joining' | 'waiting' | 'working' | 'paused' | 'crashed';
export interface Worker { name: string; doing: Doing; done: number; member: string; on: string }
export interface Entry { id: number; t: number; kind: 'in' | 'done' | 'retry' | 'dead' | 'note'; text: string }
export interface LabView { on: boolean; busy: boolean; error: string; rate: number; work: number; mode: 'ordered' | 'shared'; workers: Worker[]; log: Entry[]; sent: number; done: number; lesson: Lesson }
export type Lesson = 'start' | 'flow' | 'paused' | 'resumed' | 'crashed' | 'broken' | 'slow';

interface Delivery { topic: string; partition: number; offset: number; tag: string; attempt: number; value: string }
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const actions = ['opened an account', 'added a photo', 'changed a password', 'placed an order', 'left a review', 'asked for help'];

export class Lab {
  view: LabView = { on: false, busy: false, error: '', rate: 4, work: 200, mode: 'ordered', workers: [], log: [], sent: 0, done: 0, lesson: 'start' };
  private listeners = new Set<() => void>();
  private timers: number[] = [];
  private entry = 0;
  private due = 0;

  subscribe = (f: () => void) => (this.listeners.add(f), () => { this.listeners.delete(f); });
  get = () => this.view;
  private set(patch: Partial<LabView>) { this.view = { ...this.view, ...patch }; this.listeners.forEach((f) => f()); }
  /** Routine lines come by the dozen. They only push out each other, never a failure or a dead letter. */
  private say(kind: Entry['kind'], text: string) {
    let routine = 0, notable = 0;
    const log = [{ id: ++this.entry, t: Date.now(), kind, text }, ...this.view.log];
    this.set({ log: log.filter((e) => (e.kind === 'in' || e.kind === 'done' ? ++routine <= 8 : ++notable <= 6)) });
  }
  private worker(name: string, patch: Partial<Worker>) { this.set({ workers: this.view.workers.map((w) => (w.name === name ? { ...w, ...patch } : w)) }); }
  private find = (name: string) => this.view.workers.find((w) => w.name === name);

  tune(patch: Partial<Pick<LabView, 'rate' | 'work'>>) {
    this.set(patch);
    const live = this.view.workers.filter((w) => w.doing !== 'paused' && w.doing !== 'crashed').length;
    if (this.view.on && live && this.view.rate > (1000 / Math.max(1, this.view.work)) * live) this.set({ lesson: 'slow' });
  }

  async start() {
    this.set({ busy: true, error: '' });
    try {
      await call('POST', '/api/topics', { name: TOPIC, partitions: 3, retentionMs: 3_600_000 }).catch((e: ApiError) => { if (e.status !== 409) throw e; });
      this.set({ on: true, lesson: 'flow' });
      this.say('note', `The topic “${TOPIC}” has 3 partitions and keeps messages for one hour.`);
      this.timers.push(window.setInterval(() => void this.produce(), 250), window.setInterval(() => this.beat(), 1500));
      await this.add();
    } catch (e) {
      this.set({ error: (e as Error).message, on: false });
      this.clear();
    }
    this.set({ busy: false });
  }

  private clear() { this.timers.forEach(clearInterval); this.timers = []; }

  /** Leaves the group, so nothing waits for a tab that is gone. Messages stay. */
  async stop() {
    if (!this.view.on) return;
    this.clear();
    const members = this.view.workers.filter((w) => w.member && w.doing !== 'crashed');
    this.set({ on: false, workers: [], lesson: 'start' });
    await Promise.all(members.map((w) => call('DELETE', at('groups', GROUP, 'members', w.member)).catch(() => {})));
  }

  async wipe(deadLetters?: string) {
    this.set({ busy: true });
    await this.stop();
    const late = Date.now() + SESSION_MS + 3000; // a crashed consumer keeps the group busy until its session ends
    for (;;) {
      try { await call('DELETE', at('groups', GROUP)); break; } catch (e) { if ((e as ApiError).status !== 409 || Date.now() > late) break; await sleep(500); }
    }
    let error = '';
    for (const t of [deadLetters, TOPIC]) if (t) await call('DELETE', at('topics', t)).catch((e: ApiError) => { if (e.status !== 404 && t === TOPIC) error = e.message; });
    this.set({ busy: false, error, log: [], sent: 0, done: 0 });
  }

  private async produce(broken = false) {
    this.due = Math.min(this.due + this.view.rate / 4, this.view.rate + 1); // a throttled tab does not send a flood later
    const n = broken ? 1 : Math.floor(this.due);
    if (!broken) this.due -= n;
    if (!n) return;
    const from = this.view.sent;
    this.set({ sent: from + n });
    const messages = Array.from({ length: n }, (_, i) => { const k = from + i + 1; return { key: `user-${(k * 7) % 12}`, value: JSON.stringify({ n: k, user: `user-${(k * 7) % 12}`, action: actions[k % actions.length], ...(broken ? { broken: true } : {}) }) }; });
    try {
      const began = performance.now(), { stored } = await call<{ stored: { partition: number; offset: number }[] }>('POST', at('topics', TOPIC, 'messages'), { messages }), s = stored[0]!;
      if (broken) this.say('note', `The broken message #${from + 1} is in partition ${s.partition} at offset ${full(s.offset)}.`);
      else if (this.view.rate <= 5) this.say('in', `#${from + 1} stored in partition ${s.partition} at offset ${full(s.offset)} after ${(performance.now() - began).toFixed(1)} ms`);
      if (this.view.error) this.set({ error: '' });
    } catch (e) { this.set({ error: (e as Error).message }); }
  }
  sendBroken() { this.set({ lesson: 'broken' }); void this.produce(true); }

  private beat() {
    for (const w of this.view.workers) if (w.member && w.doing !== 'crashed' && w.doing !== 'joining') void call('POST', at('groups', GROUP, 'members', w.member, 'heartbeat')).catch(() => {});
  }

  async add() {
    const name = 'ABC'.split('').find((n) => !this.find(n));
    if (!name) return;
    this.set({ workers: [...this.view.workers, { name, doing: 'joining' as Doing, done: 0, member: '', on: '' }].sort((a, b) => a.name.localeCompare(b.name)) });
    void this.work(name);
  }
  pause(name: string) { this.worker(name, { doing: 'paused', on: '' }); this.set({ lesson: 'paused' }); this.say('note', `Consumer ${name} is paused. It stays in the group but takes nothing.`); }
  resume(name: string) { this.worker(name, { doing: 'waiting' }); this.set({ lesson: 'resumed' }); this.say('note', `Consumer ${name} continues.`); void this.work(name, true); }
  /** Stops without a word, like a killed process: the brokers only notice missing heartbeats. */
  crash(name: string) { const w = this.find(name)!; this.worker(name, { doing: 'crashed', member: '' }); this.set({ lesson: 'crashed' }); this.say('note', `Consumer ${name} crashed${w.on ? ` while it worked on ${w.on}` : ''}. The brokers do not know yet.`); }
  restart(name: string) { this.worker(name, { doing: 'joining' }); void this.work(name); }
  async leave(name: string) { const w = this.find(name)!; this.set({ workers: this.view.workers.filter((x) => x.name !== name) }); if (w.member) await call('DELETE', at('groups', GROUP, 'members', w.member)).catch(() => {}); }

  async setMode(mode: LabView['mode']) { // the group keeps its rules until everybody has left
    if (mode === this.view.mode) return;
    const names = this.view.workers.map((w) => w.name);
    this.set({ mode });
    if (!this.view.on) return;
    await Promise.all(names.map((n) => this.leave(n)));
    for (const _ of names) await this.add();
    this.say('note', mode === 'shared' ? 'Shared delivery: any consumer takes any message, order is not kept.' : 'Ordered delivery: one consumer per partition.');
  }

  private async work(name: string, joined = false) {
    if (!joined) {
      try {
        const m = await call<{ member: string }>('POST', at('groups', GROUP, 'members'), { clientId: `playground-${name}`, topics: [TOPIC], sessionTimeoutMs: SESSION_MS, mode: this.view.mode, maxAttempts: ATTEMPTS, ackTimeoutMs: ACK_MS, backoffInitialMs: BACKOFF_MS, backoffMaxMs: 10_000, backoffFactor: 2 });
        if (!this.find(name)) { void call('DELETE', at('groups', GROUP, 'members', m.member)).catch(() => {}); return; }
        this.worker(name, { member: m.member, doing: 'waiting' });
        this.say('note', `Consumer ${name} joined the group.`);
      } catch (e) { this.set({ error: (e as Error).message }); this.worker(name, { doing: 'crashed' }); return; }
    }
    const me = this.find(name)!.member;
    const active = () => { const w = this.find(name); return this.view.on && w?.member === me && w.doing !== 'paused' && w.doing !== 'crashed'; };
    while (active()) {
      let got: Delivery[];
      try {
        got = (await call<{ deliveries: Delivery[] }>('POST', at('groups', GROUP, 'members', me, 'poll'), { max: this.view.work >= 40 ? 1 : 20, waitMs: 1000 })).deliveries;
      } catch (e) {
        if (!active()) return;
        if ((e as ApiError).status === 409) { this.say('note', `Consumer ${name} was removed from the group and joins again.`); this.worker(name, { doing: 'joining' }); void this.work(name); return; }
        await sleep(1000);
        continue;
      }
      const takenBack = new Set<number>(); // where order counts, a failure takes the messages behind it back, too. They come again.
      for (const d of got) {
        if (takenBack.has(d.partition)) continue;
        const where = `partition ${d.partition}, offset ${full(d.offset)}`, body = JSON.parse(d.value) as { n: number; broken?: boolean };
        if (active()) this.worker(name, { doing: 'working', on: `#${body.n}` });
        await sleep(this.view.work);
        const w = this.find(name);
        if (!w || w.member !== me || w.doing === 'crashed') return; // died with the message in its hands
        const settle = (action: string, reason = '') => call<{ ok: boolean[] }>('POST', at('groups', GROUP, 'members', me, 'settle'), { items: [{ topic: TOPIC, partition: d.partition, offset: d.offset, tag: d.tag, action, reason }] }).then((r) => r.ok[0]!, () => false);
        if (body.broken) {
          await settle('nack', 'This message is broken on purpose');
          if (this.view.mode === 'ordered') takenBack.add(d.partition);
          if (d.attempt >= ATTEMPTS) this.say('dead', `#${body.n} failed ${ATTEMPTS} times and went to the dead letters. The queue moves on.`);
          else this.say('retry', `#${body.n} failed, attempt ${d.attempt} of ${ATTEMPTS}. Next try in ${duration(BACKOFF_MS * 2 ** (d.attempt - 1))}.`);
        } else if (await settle('ack')) {
          const now = this.find(name); // it may have been sent home while this was on its way
          if (now?.member === me) this.worker(name, { done: now.done + 1 });
          this.set({ done: this.view.done + 1 });
          if (d.attempt > 1) this.say('done', `#${body.n} done by ${name} on attempt ${d.attempt}: ${where}`);
          else if (this.view.rate <= 5) this.say('done', `#${body.n} done by ${name}: ${where}`);
        } else this.say('note', `#${body.n} was acknowledged too late. It had been taken back and will be delivered again.`);
        if (this.find(name)?.member === me && this.find(name)?.doing === 'working') this.worker(name, { doing: 'waiting', on: '' });
      }
    }
  }
}
export const lab = new Lab();
