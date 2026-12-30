/**
 * The queue behind the picture: a small simulation, stepped by the clock of the page. It knows nothing
 * about drawing. Distances are counted in messages, so "how far back" and "how many wait" are the same number.
 */
export const LANES = 3, TAIL = 62, GROUPS = ["payment", "inventory", "shipping", "notification"] as const;
/** Where each group reads, in messages behind the newest. */
export const HOME = [5, 8, 11, 14] as const;
export const SHIPPING = 2, NOTIFICATION = 3, FOLLOWED = "customer-9", ATTEMPTS = 3;
/** Seconds before the second and third attempt. */
export const WAITS = [1, 2] as const;
export const INBOUND = 2.6, INSIDE = 0.9, RETURN = 1.3;

export interface Msg { id: number; key: string; lane: number; from: number; born: number; index: number; broken: boolean; attempts: number; dead: number; only: number }
export interface Reader { done: number; at: number; flash: number; retry: number; hold: number }
export interface Lane { head: number; belt: number; msgs: Msg[] }

/** Like the real thing: the same key always gives the same partition. */
export const lane = (key: string) => { let h = 51; for (const c of key) h = Math.imul(h ^ c.charCodeAt(0), 16777619) >>> 0; return ((h ^ (h >>> 15)) >>> 0) % LANES; };

export class Flow {
  time = 0; rate = 6; paused = GROUPS.map(() => false); auto = false;
  lanes: Lane[] = Array.from({ length: LANES }, () => ({ head: 0, belt: 0, msgs: [] }));
  readers: Reader[][] = GROUPS.map(() => this.lanes.map(() => ({ done: 0, at: 0, flash: 0, retry: 0, hold: 0 })));
  /** On the way to the broker, or inside it. */
  coming: Msg[] = [];
  /** Given up, waiting in the tray for a person. */
  dead: Msg[] = [];
  total = GROUPS.map(() => 0);
  private due = 0; private next = 1; private mended = false;

  constructor() { this.run(26); }
  run(seconds: number) { for (let t = 0; t < seconds; t += 1 / 30) this.step(1 / 30); }

  private make(broken = false): Msg {
    const id = this.next++, key = id % 5 === 0 ? FOLLOWED : `customer-${[2, 7, 4, 11, 1, 6, 3, 10, 5, 8, 12][id % 11]}`;
    return { id, key, lane: lane(key), from: id % 3, born: this.time, index: -1, broken, attempts: 0, dead: 0, only: -1 };
  }

  /** The next message of the followed customer that shipping has not reached yet cannot be handled. */
  spoil(): boolean {
    const l = this.lanes[lane(FOLLOWED)]!, r = this.readers[SHIPPING]![lane(FOLLOWED)]!;
    if (l.msgs.some((m) => m.broken && !m.dead && m.index >= r.done)) return false;
    const m = l.msgs.find((x) => x.index >= r.done + 1 && x.key === FOLLOWED && x.only < 0) ?? l.msgs.find((x) => x.index >= r.done + 1);
    if (m) m.broken = true;
    return !!m;
  }
  /** Back to the topic, but only for the group that failed. The cause is fixed by now. */
  sendBack() {
    const m = this.dead.shift();
    if (m) this.coming.push({ ...m, born: this.time - INBOUND + RETURN, index: -1, broken: false, attempts: 0, dead: 0, only: SHIPPING });
  }

  waiting(g: number) { return this.lanes.reduce((n, l, i) => n + Math.max(0, l.head - HOME[g]! - this.readers[g]![i]!.done), 0); }

  step(dt: number) {
    this.time += dt;
    this.due += this.rate * dt;
    while (this.due >= 1) { this.due--; this.coming.push(this.make()); }
    this.coming = this.coming.filter((m) => {
      if (this.time - m.born < INBOUND + INSIDE) return true;
      const l = this.lanes[m.lane]!;
      m.index = l.head++; l.msgs.push(m);
      return false;
    });
    for (const l of this.lanes) {
      l.belt += (l.head - l.belt) * (1 - Math.exp(-dt * 7)); // each new message pushes the belt on by one place
      while (l.msgs.length && l.msgs[0]!.index < l.head - TAIL && this.readers.every((r, g) => r[this.lanes.indexOf(l)]!.done > l.msgs[0]!.index || this.paused[g] || l.msgs[0]!.index < l.head - TAIL * 2)) l.msgs.shift();
    }
    this.readers.forEach((row, g) => row.forEach((r, i) => {
      const l = this.lanes[i]!, ready = l.belt - HOME[g]!;
      r.flash = Math.max(0, r.flash - dt * 5);
      if (!this.paused[g] && r.done + 1 <= ready + 0.02) {
        const m = l.msgs[r.done - (l.msgs[0]?.index ?? 0)];
        if (m && g === SHIPPING && m.broken) {
          if (this.time >= r.retry) {
            m.attempts++; r.flash = 1;
            if (m.attempts >= ATTEMPTS) { m.dead = this.time; this.dead.push(m); r.done++; r.retry = 0; if (this.dead.length > 5) this.dead.shift(); }
            else r.retry = this.time + WAITS[m.attempts - 1]!;
          }
        } else if (!m || m.only < 0 || m.only === g) {
          r.hold += dt * 11;
          if (r.hold >= 1) { r.hold = 0; r.done++; this.total[g]!++; r.flash = 1; }
        } else r.done++; // sent back for another group only
      }
      r.at += (r.done - r.at) * (1 - Math.exp(-dt * 10));
    }));
  }

  /** What each part of the story needs. Called when the reader of the page moves on. */
  scene(stage: number) {
    this.rate = 6;
    this.paused = GROUPS.map((_, g) => stage === 6 && g === NOTIFICATION);
    if (stage === 7 || (stage === 8 && !this.dead.length)) this.spoil();
    if (stage !== 8) this.mended = false;
    else if (this.dead.length && !this.mended && this.time - this.dead[0]!.dead > 4) { this.mended = true; this.sendBack(); }
  }
}
