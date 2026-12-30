import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { Cluster } from './api.ts';
import { ago, short } from './format.ts';
import { attention, clusterState, recent } from './health.ts';
import { snippets } from './snippets.ts';

const replica = (broker: number, inSync = true) => ({ broker, role: broker === 1 ? 'leader' : 'follower', end: 10, lag: 0, inSync });
const cluster = (patch: object = {}) => ({
  broker: 1, controller: 1, at: 100_000, brokers: [{ id: 1, up: true }, { id: 2, up: true }], groups: [], history: [],
  topics: [{ name: 'orders', offline: 0, underReplicated: 0, partitions: [{ partition: 0, leader: 1, replicas: [replica(1), replica(2)] }] }], ...patch,
}) as unknown as Cluster;
const group = (patch: object) => ({ name: 'payment', state: 'active', lag: 0, retrying: 0, ...patch });

test('the first sentence tells the worst thing', () => {
  assert.equal(clusterState(cluster()).tone, 'good');
  assert.equal(clusterState(cluster({ topics: [] })).text, 'The cluster is ready');
  assert.match(clusterState(cluster({ brokers: [{ id: 1, up: true }, { id: 2, up: false }] })).text, /Broker 2 does not answer/);
  assert.equal(clusterState(cluster({ topics: [{ name: 'orders', offline: 1, underReplicated: 1, partitions: [] }] })).tone, 'critical');
  assert.match(clusterState(cluster({ controller: 0 })).text, /no controller/);
});

test('what needs a person, and nothing else', () => {
  assert.deepEqual(attention(cluster({ groups: [group({ lag: 5 })] }), 1000), []);
  assert.match(attention(cluster({ groups: [group({ lag: 1001 })] }), 1000)[0]!.text, /behind/);
  assert.match(attention(cluster({ groups: [group({ lag: 5, state: 'empty' })] }), 1000)[0]!.text, /Nobody is consuming/);
  const dead = { name: 'orders.payment.dlq', offline: 0, underReplicated: 0, partitions: [], dlq: { topic: 'orders', group: 'payment', pending: 2 } };
  const list = attention(cluster({ topics: [dead], groups: [group({ retrying: 1 })] }), 1000);
  assert.deepEqual(list.map((a) => a.tone), ['critical', 'warning']);
});

test('rates use the last five full seconds, not the one that is running', () => {
  const history = Array.from({ length: 12 }, (_, i) => ({ t: 89 + i, in: i === 11 ? 999 : 10 }));
  assert.equal(recent(cluster({ history }), 'in'), 10);
});

test('times and identifiers', () => {
  assert.deepEqual([ago(1000, 2000), ago(0, 4900), ago(5000, 0)], ['just now', '4 s ago', 'just now']);
  assert.equal(short('shipping-346ff43de95de75e'), 'shipping-346ff43d…e75e');
});

test('every client example names the topic, the group and an address of this cluster', () => {
  for (const s of snippets(['10.0.0.1:7150'], 'http://10.0.0.1:7160', 'orders', 'billing')) {
    assert.ok(s.publish.includes('orders') && s.consume.includes('billing') && /10\.0\.0\.1/.test(s.publish), s.name);
  }
});
