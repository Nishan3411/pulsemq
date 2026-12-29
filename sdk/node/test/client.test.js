// Tests against real broker processes. PULSEMQ_BIN names the broker binary.
import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import net from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { Client, ConnectionError, ErrorCode, PermanentError, StaleDeliveryError } from '../src/index.js';

const bin = process.env.PULSEMQ_BIN ?? path.resolve(import.meta.dirname, '../../../bin/pulsemq');
const firstPort = Number(process.env.PULSEMQ_TEST_PORT ?? 7150); // uses up to 20 ports from here

const reserved = new Set(); // a broker that is restarting has its port closed for a moment

async function freePorts(n) {
  const ports = [];
  for (let port = firstPort; port < firstPort + 20 && ports.length < n; port++) {
    if (reserved.has(port)) continue;
    const server = net.createServer().listen(port, '127.0.0.1');
    try {
      await once(server, 'listening');
      ports.push(port);
      reserved.add(port);
      server.close();
      await once(server, 'close');
    } catch { /* in use */ }
  }
  assert.equal(ports.length, n, 'not enough free ports');
  return ports;
}

class Cluster {
  static async start(n, env = {}) {
    const c = new Cluster();
    c.env = { ...process.env, ...env };
    c.dir = await mkdtemp(path.join(tmpdir(), 'pulsemq-node-'));
    c.addresses = (await freePorts(n)).map((p) => `127.0.0.1:${p}`);
    c.procs = [];
    for (let i = 0; i < n; i++) c.spawn(i);
    return c;
  }
  spawn(i) {
    this.procs[i] = spawn(bin, ['broker', '-id', `${i + 1}`, '-listen', this.addresses[i], '-http', 'off',
      '-peers', this.addresses.map((a, k) => `${k + 1}=${a}`).join(','), '-data', path.join(this.dir, `${i}`),
      '-election-timeout', '500ms', '-log-level', 'error'], { stdio: ['ignore', 'ignore', 'inherit'], env: this.env });
  }
  async kill(i) {
    const exited = once(this.procs[i], 'exit');
    this.procs[i].kill('SIGKILL');
    await exited;
  }
  async close() {
    await Promise.all(this.procs.map((_, i) => this.kill(i)));
    await rm(this.dir, { recursive: true });
  }
}

let cluster;
let client;
before(async () => {
  cluster = await Cluster.start(3);
  client = new Client({ brokers: cluster.addresses });
});
after(async () => {
  client?.close();
  await cluster?.close();
});

test('messages keep key, headers, order and position', async () => {
  await client.createTopic('basic', { partitions: 2 });
  await assert.rejects(client.createTopic('basic'), { code: ErrorCode.topicExists });
  await client.createTopic('basic', { existOk: true });
  const p = client.producer();
  const places = await Promise.all(Array.from({ length: 50 }, (_, i) =>
    p.send('basic', { key: 'k', value: `héllo ${i}`, headers: { h: Buffer.from([0, 255]) } })));
  const c = await client.consumer({ group: 'g', topics: 'basic' });
  const got = [];
  while (got.length < 50) {
    const batch = await c.poll();
    got.push(...batch);
    await c.ack(...batch);
  }
  assert.deepEqual(got.map((m) => m.value.toString()), Array.from({ length: 50 }, (_, i) => `héllo ${i}`));
  assert.deepEqual(got.map((m) => ({ partition: m.partition, offset: m.offset })), places);
  assert.equal(got[0].key.toString(), 'k');
  assert.deepEqual([...got[0].headers.h], [0, 255]);
  assert.equal(c.assigned.length, 2);
  await c.close();
  const { messages, end, next } = await client.fetch('basic', places[0].partition, 0);
  assert.equal(messages.length, 50);
  assert.equal(next, end);
});

test('failures are retried, dead-lettered and redriven', async () => {
  await client.createTopic('work', { partitions: 1 });
  await client.producer().sendBatch('work', [{ value: 'good' }, { value: 'bad' }, { value: 'hopeless' }]);
  const seen = [];
  const c = await client.consumer({ group: 'w', topics: 'work', maxAttempts: 2, backoffInitialMs: 50 });
  const done = c.run((m) => {
    const value = m.value.toString();
    seen.push([value, m.attempt]);
    if (value === 'bad') throw new Error('cannot parse');
    if (value === 'hopeless') throw new PermanentError('never works');
  });
  let letters = [];
  for (let i = 0; i < 150 && letters.length < 2; i++) {
    await sleep(100);
    letters = await client.admin('dlq.list', { topic: 'work.w.dlq' }).then((v) => v.letters ?? [], () => []);
  }
  await c.close();
  await done;
  assert.deepEqual(seen, [['good', 1], ['bad', 1], ['bad', 2], ['hopeless', 1]]);
  assert.deepEqual(letters.map((l) => [l.message.value, l.reason, l.attempts]), [['bad', 'cannot parse', 2], ['hopeless', 'never works', 1]]);
  assert.equal((await client.admin('dlq.redrive', { topic: 'work.w.dlq', all: true })).resolved, 2);
  const again = await client.consumer({ group: 'w', topics: 'work' });
  assert.deepEqual((await again.poll()).map((m) => m.value.toString()), ['bad', 'hopeless']);
  await again.close();
});

test('a late acknowledgement is refused and the message repeated', async () => {
  await client.createTopic('late', { partitions: 1 });
  await client.producer().send('late', { value: 'x' });
  const c = await client.consumer({ group: 'g', topics: 'late', ackTimeoutMs: 200, backoffInitialMs: 50 });
  const [first] = await c.poll();
  await sleep(600);
  await assert.rejects(c.ack(first), StaleDeliveryError);
  const [again] = await c.poll();
  assert.deepEqual([again.offset, again.attempt], [first.offset, 2]);
  await c.ack(again);
  await c.close();
});

test('nothing acknowledged is lost when a broker is killed', async () => {
  await client.createTopic('kill', { partitions: 3 });
  const total = 1500;
  let sent = false;
  const producing = (async () => {
    const p = client.producer();
    for (let i = 0; i < total; i += 10) {
      await p.sendBatch('kill', Array.from({ length: 10 }, (_, k) => ({ key: `${k}`, value: `${i + k}` })));
    }
    sent = true;
  })();
  const c = await client.consumer({ group: 'g', topics: 'kill' });
  const got = new Set();
  let killed = false;
  const deadline = Date.now() + 60000;
  while ((got.size < total || !sent) && Date.now() < deadline) {
    const batch = await c.poll({ max: 200, waitMs: 1000 });
    await c.ack(...batch).catch((e) => { if (!(e instanceof StaleDeliveryError)) throw e; });
    for (const m of batch) got.add(Number(m.value.toString()));
    if (!killed && got.size > 200) {
      killed = true;
      await cluster.kill(0);
    }
  }
  await producing;
  await c.close();
  cluster.spawn(0);
  assert.ok(killed);
  assert.deepEqual([...got].sort((a, b) => a - b), Array.from({ length: total }, (_, i) => i));
});

test('a wrong token is refused', async () => {
  const guarded = await Cluster.start(1, { PULSEMQ_ADMIN_TOKEN: 'secret' });
  const ok = new Client({ brokers: guarded.addresses, token: 'secret' });
  const wrong = new Client({ brokers: guarded.addresses, token: 'wrong' });
  try {
    assert.equal((await ok.admin('cluster')).brokers.length, 1);
    await assert.rejects(wrong.admin('cluster'), { code: ErrorCode.unauthorized });
  } finally {
    ok.close();
    wrong.close();
    await guarded.close();
  }
  await assert.rejects(new Client({ brokers: guarded.addresses, requestTimeoutMs: 200 }).admin('cluster'), ConnectionError);
});
