import assert from 'node:assert/strict';
import { test } from 'node:test';
import { axis, bytes, count, duration, rate, retention } from './format.ts';

test('numbers', () => {
  assert.deepEqual([0, 9999, 10000, 12900, 999960, 4.2e6].map(count), ['0', '9,999', '10K', '12.9K', '1M', '4.2M']);
  assert.deepEqual([0, 0.04, 0.4, 9.96, 250].map(rate), ['0', '0.1', '0.4', '10', '250']);
  assert.deepEqual([0, 999, 1000, 1.5e6].map(bytes), ['0 B', '999 B', '1 KB', '1.5 MB']);
});

test('durations', () => {
  assert.deepEqual([500, 1500, 60_000, 3_660_000, 604_800_000].map(duration), ['500 ms', '1.5 s', '1 min', '1 h 1 min', '7 d']);
  assert.equal(retention(-1, -1), 'unlimited');
  assert.equal(retention(604_800_000, 1e9), '7 d, or 1 GB per partition');
});

test('axis ticks are clean and cover the data', () => {
  assert.deepEqual(axis(0), [0, 1, 2]);
  assert.deepEqual(axis(3), [0, 2, 4]);
  assert.deepEqual(axis(97), [0, 50, 100]);
  for (let v = 1; v < 5000; v++) {
    const ticks = axis(v);
    assert.ok(ticks[2]! >= v && ticks.every(Number.isInteger), `${v}: ${ticks}`);
  }
});
