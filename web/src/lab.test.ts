import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Lab, type Entry } from './lab.ts';

test('a dead letter stays on the list while the messages behind it are done', () => {
  const lab = new Lab(), say = (kind: Entry['kind'], text: string) => (lab as unknown as { say(k: string, t: string): void }).say(kind, text);
  say('retry', 'failed');
  say('dead', 'set aside');
  for (let i = 0; i < 50; i++) say('done', `#${i}`);
  assert.deepEqual(lab.view.log.map((e) => e.text), ['#49', '#48', '#47', '#46', '#45', '#44', '#43', '#42', 'set aside', 'failed']);
  for (let i = 0; i < 9; i++) say('note', `note ${i}`);
  assert.equal(lab.view.log.length, 14);
});

test('after a failure the messages behind it are left alone, because the broker took them back', async () => {
  const delivery = (partition: number, offset: number, broken = false) => ({ topic: 'playground', partition, offset, tag: String(offset), attempt: 3, value: JSON.stringify({ n: offset, broken }) });
  const batches = [[delivery(0, 1), delivery(0, 2, true), delivery(0, 3), delivery(1, 7)]], settled: string[] = [];
  const old = globalThis.fetch;
  Object.assign(globalThis, { window: globalThis, sessionStorage: { getItem: () => null } });
  const lab = new Lab();
  globalThis.fetch = (async (path: string, init?: RequestInit) => {
    let answer: unknown = {};
    if (path.endsWith('/members')) answer = { member: 'm' };
    if (path.endsWith('/messages')) answer = { stored: [{ partition: 0, offset: 0 }] };
    if (path.endsWith('/poll')) { answer = { deliveries: batches.shift() ?? [] }; await new Promise((r) => setTimeout(r, 5)); }
    if (path.endsWith('/settle')) { const [i] = (JSON.parse(String(init!.body)) as { items: { offset: number; action: string }[] }).items; settled.push(`${i!.offset} ${i!.action}`); answer = { ok: [true] }; }
    return new Response(JSON.stringify(answer), { headers: { 'Content-Type': 'application/json' } });
  }) as typeof fetch;
  lab.tune({ rate: 0, work: 0 });
  await lab.start();
  await new Promise((r) => setTimeout(r, 150));
  await lab.stop();
  globalThis.fetch = old;
  assert.deepEqual(settled, ['1 ack', '2 nack', '7 ack']);
  assert.ok(lab.view.log.some((e) => e.kind === 'dead'));
});
