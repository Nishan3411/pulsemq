import net from 'node:net';
import { randomBytes } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { Reader, Writer } from './wire.js';

const Api = {
  hello: 1, createTopic: 3, deleteTopic: 4, produce: 5, fetch: 6,
  join: 7, heartbeat: 8, leave: 9, poll: 10, settle: 11, admin: 12,
};

export const ErrorCode = Object.freeze({
  internal: 1, notLeader: 2, unknownTopic: 3, unknownMember: 4, unauthorized: 5, badRequest: 6,
  topicExists: 7, tooLarge: 8, timeout: 9, notReady: 10, offsetOutOfRange: 11, corrupt: 12,
  forbidden: 13, conflict: 14,
});

const retriableCodes = new Set([ErrorCode.notLeader, ErrorCode.timeout, ErrorCode.notReady]);

/** An error reported by a broker; `code` is one of ErrorCode. */
export class PulseMQError extends Error {
  constructor(code, message) {
    super(message);
    this.name = 'PulseMQError';
    this.code = code;
  }
}

/** The connection failed, so the outcome of the request is unknown. */
export class ConnectionError extends Error {
  constructor(message) {
    super(message);
    this.name = 'ConnectionError';
  }
}

/** A settled delivery had timed out or been revoked; it will be repeated. */
export class StaleDeliveryError extends Error {
  constructor(message) {
    super(message);
    this.name = 'StaleDeliveryError';
  }
}

/** Throw from a handler to dead-letter the message without more attempts. */
export class PermanentError extends Error {
  constructor(message, options) {
    super(message, options);
    this.name = 'PermanentError';
  }
}

const retriable = (e) => e instanceof ConnectionError || (e instanceof PulseMQError && retriableCodes.has(e.code));

function writeRecord(w, r) {
  w.i64(r.timestamp || Date.now()).bytes(r.key).bytes(r.value);
  const headers = Object.entries(r.headers ?? {});
  w.u16(headers.length);
  for (const [name, value] of headers) w.string(name).bytes(value);
}

function readRecord(r) {
  const timestamp = r.i64();
  const key = r.bytes();
  const value = r.bytes() ?? Buffer.alloc(0);
  const headers = Object.create(null);
  for (let n = r.u16(); n > 0; n--) {
    const name = r.string();
    headers[name] = r.bytes() ?? Buffer.alloc(0);
  }
  return { key, value, headers, timestamp };
}

class Connection {
  #socket;
  #pending = new Map();
  #next = 0;
  #chunks = [];
  #size = 0;
  closed = false;

  static async open(address, clientId, token) {
    const at = address.lastIndexOf(':');
    const c = new Connection();
    await new Promise((resolve, reject) => {
      const s = net.connect({ host: address.slice(0, at).replace(/^\[|\]$/g, ''), port: Number(address.slice(at + 1)), noDelay: true });
      const timer = setTimeout(() => s.destroy(new Error('connect timed out')), 3000);
      s.once('connect', () => { clearTimeout(timer); resolve(); });
      s.on('error', (e) => { clearTimeout(timer); reject(new ConnectionError(`${address}: ${e.message}`)); });
      s.on('close', () => c.close());
      s.on('data', (d) => c.#receive(d));
      c.#socket = s;
    });
    try {
      await c.call(Api.hello, new Writer().u16(1).string(clientId).string(token).i32(0).finish(), 5000);
    } catch (e) {
      c.close();
      throw e;
    }
    return c;
  }

  call(api, payload, timeoutMs) {
    if (this.closed) return Promise.reject(new ConnectionError('connection is closed'));
    this.#next = (this.#next + 1) >>> 0;
    const correlation = this.#next;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#pending.delete(correlation);
        reject(new ConnectionError('no reply from the broker'));
      }, timeoutMs);
      this.#pending.set(correlation, { resolve, reject, timer });
      const head = Buffer.allocUnsafe(10);
      head.writeUInt32BE(6 + payload.length, 0);
      head.writeUInt8(api, 4);
      head.writeUInt8(0, 5);
      head.writeUInt32BE(correlation, 6);
      this.#socket.cork();
      this.#socket.write(head);
      this.#socket.write(payload);
      this.#socket.uncork();
    });
  }

  #receive(chunk) {
    this.#chunks.push(chunk);
    this.#size += chunk.length;
    while (this.#size >= 4) {
      if (this.#chunks[0].length < 4) this.#chunks = [Buffer.concat(this.#chunks)];
      const length = this.#chunks[0].readUInt32BE(0);
      if (length < 6 || length > 64 << 20) return this.close();
      if (this.#size < 4 + length) return;
      const all = this.#chunks.length === 1 ? this.#chunks[0] : Buffer.concat(this.#chunks);
      const frame = all.subarray(4, 4 + length);
      this.#chunks = [all.subarray(4 + length)];
      this.#size -= 4 + length;
      const correlation = frame.readUInt32BE(0);
      const waiter = this.#pending.get(correlation);
      if (!waiter) continue;
      this.#pending.delete(correlation);
      clearTimeout(waiter.timer);
      const code = frame.readUInt16BE(4);
      if (code) waiter.reject(new PulseMQError(code, frame.toString('utf8', 6)));
      else waiter.resolve(frame.subarray(6));
    }
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.#socket?.destroy();
    for (const { reject, timer } of this.#pending.values()) {
      clearTimeout(timer);
      reject(new ConnectionError('connection lost'));
    }
    this.#pending.clear();
  }
}

/**
 * A connection to a cluster. Any broker serves any request, so one address is
 * enough; several let the client move on when a broker is down.
 */
export class Client {
  #brokers;
  #token;
  #index;
  #connection = null;
  #opening = null;
  #closed = false;

  constructor({ brokers = ['127.0.0.1:7150'], token = '', clientId = 'node-client', requestTimeoutMs = 30000 } = {}) {
    this.#brokers = Array.isArray(brokers) ? brokers : [brokers];
    if (this.#brokers.length === 0) throw new TypeError('at least one broker address is required');
    this.#token = token;
    this.#index = Math.floor(Math.random() * this.#brokers.length);
    this.clientId = clientId;
    this.requestTimeoutMs = requestTimeoutMs;
  }

  close() {
    this.#closed = true;
    this.#connection?.close();
  }

  async #connect() {
    if (this.#closed) throw new Error('client is closed');
    if (this.#connection && !this.#connection.closed) return this.#connection;
    this.#opening ??= (async () => {
      let last;
      for (let i = 0; i < this.#brokers.length; i++) {
        const address = this.#brokers[this.#index++ % this.#brokers.length];
        try {
          const c = await Connection.open(address, this.clientId, this.#token);
          if (this.#closed) {
            c.close();
            throw new Error('client is closed');
          }
          this.#connection = c;
          return c;
        } catch (e) {
          if (!retriable(e)) throw e;
          last = e;
        }
      }
      throw new ConnectionError(`no broker is reachable: ${last.message}`);
    })().finally(() => { this.#opening = null; });
    return this.#opening;
  }

  /** @internal One attempt, without retries. */
  async callOnce(api, payload, timeoutMs) {
    return (await this.#connect()).call(api, payload, timeoutMs);
  }

  /** @internal Retries transient failures until the timeout. */
  async call(api, payload, timeoutMs = this.requestTimeoutMs) {
    const deadline = Date.now() + timeoutMs;
    for (let wait = 20, attempts = 1; ; wait = Math.min(wait * 2, 500), attempts++) {
      try {
        return await this.callOnce(api, payload, Math.max(10, deadline - Date.now()));
      } catch (e) {
        e.attempts = attempts;
        if (!retriable(e) || Date.now() + wait > deadline) throw e;
      }
      await sleep(wait * (1 + Math.random()));
    }
  }

  /** Creates a topic. Zero selects the broker's default, -1 unlimited retention. */
  async createTopic(name, { partitions = 0, replicationFactor = 0, retentionMs = 0, retentionBytes = 0, segmentBytes = 0, existOk = false } = {}) {
    const w = new Writer().string(name).i32(partitions).i32(replicationFactor);
    try {
      await this.call(Api.createTopic, w.i64(retentionMs).i64(retentionBytes).i64(segmentBytes).finish());
    } catch (e) {
      // A repeated attempt finds the topic its predecessor created.
      if (e.code !== ErrorCode.topicExists || !(existOk || e.attempts > 1)) throw e;
    }
  }

  async deleteTopic(name) {
    await this.call(Api.deleteTopic, new Writer().string(name).finish());
  }

  /** Reads committed records without a group. */
  async fetch(topic, partition, offset, { maxBytes = 1 << 20, waitMs = 0 } = {}) {
    const q = new Writer().string(topic).i32(partition).i64(offset).i32(maxBytes).u32(waitMs).finish();
    const r = new Reader(await this.call(Api.fetch, q, this.requestTimeoutMs + waitMs));
    const start = r.i64();
    const end = r.i64();
    const next = r.i64();
    const messages = r.list(() => ({ topic, partition, offset: r.i64(), ...readRecord(r) }));
    return { messages, start, end, next };
  }

  /** Runs a management operation, for example `admin('cluster')`. */
  async admin(operation, body = {}) {
    const raw = await this.call(Api.admin, new Writer().string(operation).bytes(JSON.stringify(body)).finish());
    return raw.length ? JSON.parse(raw.toString('utf8')) : null;
  }

  producer(options) {
    return new Producer(this, options);
  }

  /** Joins a consumer group. */
  async consumer(options) {
    const c = new Consumer(this, options);
    await c.start();
    return c;
  }
}

/**
 * Sends records. A batch is retried under one sequence number, so a retry after
 * a lost reply does not store it twice. Records sent by one producer keep their
 * order within a partition.
 */
export class Producer {
  #client;
  #acks;
  #id = randomBytes(8).readBigUInt64BE() | 1n;
  #sequence = 0n;
  #tail = Promise.resolve();

  constructor(client, { acks = 'quorum' } = {}) {
    if (acks !== 'quorum' && acks !== 'leader') throw new TypeError("acks must be 'quorum' or 'leader'");
    this.#client = client;
    this.#acks = acks === 'quorum' ? 2 : 1;
  }

  /** Sends one record ({ value, key, headers }) and resolves with its place once acknowledged. */
  async send(topic, record, options) {
    return (await this.sendBatch(topic, [record], options))[0];
  }

  /** Sends many records in one request, which is far faster than one by one. */
  sendBatch(topic, records, { partition = -1 } = {}) {
    if (records.length === 0) return Promise.resolve([]);
    const result = this.#tail.then(async () => { // one batch at a time keeps the order
      const w = new Writer().string(topic).i32(partition).u8(this.#acks).u64(this.#id).u64(++this.#sequence);
      const r = new Reader(await this.#client.call(Api.produce, w.list(records, writeRecord).finish()));
      return r.list(() => ({ partition: r.i32(), offset: r.i64() }));
    });
    this.#tail = result.catch(() => {});
    return result;
  }
}

/** A member of a consumer group. Create it with `client.consumer()`. */
export class Consumer {
  #client;
  #joinRequest;
  #timer = null;
  #heartbeatRunning = false;
  #joining = null;
  #closed = false;
  #shared;
  member = '';
  assigned = [];

  constructor(client, {
    group, topics, mode = '', start = '', maxAttempts = 0, ackTimeoutMs = 0,
    backoffInitialMs = 0, backoffMaxMs = 0, backoffFactor = 0, sessionTimeoutMs = 10000,
  }) {
    this.#client = client;
    this.group = group;
    this.#shared = mode === 'shared';
    const names = Array.isArray(topics) ? topics : [topics];
    this.#joinRequest = new Writer().string(group).string(client.clientId).list(names, (w, t) => w.string(t))
      .u32(sessionTimeoutMs).string(mode).string(start).i32(maxAttempts).i64(ackTimeoutMs)
      .i64(backoffInitialMs).i64(backoffMaxMs).u32(Math.round(backoffFactor * 1000)).finish();
  }

  /** @internal */
  async start() {
    const session = await this.#join();
    this.#timer = setInterval(() => this.#heartbeat(session / 3), session / 3);
  }

  #membership(raw) {
    const r = new Reader(raw);
    const member = r.string();
    r.u32();
    const session = r.u32();
    return { member, session, assigned: r.list(() => ({ topic: r.string(), partition: r.i32() })) };
  }

  #join() {
    this.#joining ??= (async () => {
      const m = this.#membership(await this.#client.call(Api.join, this.#joinRequest));
      this.member = m.member;
      this.assigned = m.assigned;
      return m.session;
    })().finally(() => { this.#joining = null; });
    return this.#joining;
  }

  #ref(member) {
    return new Writer().string(this.group).string(member).finish();
  }

  #forget(member) {
    if (this.member !== member) return;
    this.member = '';
    this.assigned = [];
  }

  async #heartbeat(timeoutMs) {
    const member = this.member;
    if (!member || this.#heartbeatRunning) return;
    this.#heartbeatRunning = true;
    try {
      const m = this.#membership(await this.#client.call(Api.heartbeat, this.#ref(member), timeoutMs));
      if (this.member === member) this.assigned = m.assigned;
    } catch {
      // poll notices an expired membership and joins again
    } finally {
      this.#heartbeatRunning = false;
    }
  }

  /** Waits up to waitMs for deliveries. */
  async poll({ max = 100, waitMs = 5000 } = {}) {
    while (!this.#closed) {
      if (!this.member) {
        await this.#join();
        continue;
      }
      const member = this.member;
      const q = new Writer().string(this.group).string(member).i32(max).i32(4 << 20).u32(waitMs).finish();
      try {
        const r = new Reader(await this.#client.callOnce(Api.poll, q, waitMs + 10000));
        r.u32();
        return r.list(() => ({
          topic: r.string(), partition: r.i32(), offset: r.i64(), tag: r.u64(), attempt: r.u32(), ...readRecord(r), member,
        }));
      } catch (e) {
        if (this.#closed) break;
        if (e.code === ErrorCode.unknownMember) {
          this.#forget(member);
          continue;
        }
        if (!retriable(e)) throw e;
        if (e instanceof ConnectionError || e.code === ErrorCode.timeout) await this.#abandon(member);
      }
      await sleep(100);
    }
    return [];
  }

  // The lost reply may have carried deliveries. Leaving returns them to the
  // group at once instead of after the acknowledgement timeout.
  async #abandon(member) {
    await this.#client.call(Api.leave, this.#ref(member), 2000).catch(() => {});
    this.#forget(member);
  }

  async #settle(messages, action, delayMs, reason) {
    if (messages.length === 0) return;
    const w = new Writer().string(this.group).string(messages[0].member).list(messages, (o, m) =>
      o.string(m.topic).i32(m.partition).i64(m.offset).u64(m.tag).u8(action).i64(Math.round(delayMs)).string(reason.slice(0, 1000)));
    const r = new Reader(await this.#client.call(Api.settle, w.finish()));
    const stale = r.list(() => r.u8()).filter((ok) => ok === 0).length;
    if (stale) throw new StaleDeliveryError(`${stale} of ${messages.length} deliveries were no longer valid and will be repeated`);
  }

  /** Marks messages as processed. Once resolved this is committed in the cluster. */
  ack(...messages) { return this.#settle(messages, 1, 0, ''); }

  /** Reports a failure; retried after delayMs or the group's backoff. */
  nack(message, reason = '', { delayMs = -1 } = {}) { return this.#settle([message], 2, delayMs, reason); }

  /** Moves a message to the dead-letter queue without further attempts. */
  reject(message, reason = '') { return this.#settle([message], 3, 0, reason); }

  /** Allows more time before the delivery times out. */
  extend(message, ms) { return this.#settle([message], 4, ms, ''); }

  /**
   * Processes messages one by one until the consumer is closed or the signal
   * aborts. Returning acknowledges, throwing retries, and throwing
   * PermanentError dead-letters. Handlers must tolerate repeats.
   */
  async run(handler, { signal } = {}) {
    const settle = async (work) => {
      try {
        await work;
      } catch (e) {
        if (!(e instanceof StaleDeliveryError)) throw e;
      }
    };
    while (!this.#closed && !signal?.aborted) {
      const failed = new Set();
      let done = [];
      for (const m of await this.poll({ waitMs: 1000 })) {
        if (signal?.aborted) break;
        const lane = `${m.topic}/${m.partition}`;
        if (failed.has(lane)) continue; // revoked together with the failed message
        try {
          await handler(m);
          done.push(m);
        } catch (e) {
          await settle(this.ack(...done));
          done = [];
          const reason = String(e?.message || e);
          await settle(e instanceof PermanentError ? this.reject(m, reason) : this.nack(m, reason));
          if (!this.#shared) failed.add(lane);
        }
      }
      await settle(this.ack(...done));
    }
  }

  /** Leaves the group. Unsettled deliveries go to other members at once. */
  async close() {
    if (this.#closed) return;
    this.#closed = true;
    clearInterval(this.#timer);
    if (this.member) await this.#client.call(Api.leave, this.#ref(this.member), 3000).catch(() => {});
  }
}
