import assert from "node:assert/strict";
import { test } from "node:test";
import { Flow, FOLLOWED, GROUPS, HOME, lane, LANES, NOTIFICATION, SHIPPING } from "./flow.ts";

test("the same key always takes the same partition, and all partitions are used", () => {
  assert.equal(lane(FOLLOWED), lane(FOLLOWED));
  assert.equal(new Set(Array.from({ length: 12 }, (_, i) => lane(`customer-${i + 1}`))).size, LANES);
});
test("everybody keeps up, in order, and nothing is skipped", () => {
  const f = new Flow(); f.run(20);
  GROUPS.forEach((_, g) => assert.ok(f.waiting(g) < 6, `${GROUPS[g]} waits for ${f.waiting(g)}`));
  for (const l of f.lanes) l.msgs.forEach((m, i) => assert.equal(m.index, l.msgs[0]!.index + i));
});
test("a paused group falls behind alone, then catches up", () => {
  const f = new Flow(); f.paused[NOTIFICATION] = true; f.run(10);
  const n = f.waiting(NOTIFICATION);
  assert.ok(n > 45 && n < 75, `${n} wait`);
  assert.ok(f.waiting(SHIPPING) < 6);
  f.paused[NOTIFICATION] = false; f.run(8);
  assert.ok(f.waiting(NOTIFICATION) < 6, `${f.waiting(NOTIFICATION)} still wait`);
});
test("a broken message holds up its own partition for one group, then is set aside", () => {
  const f = new Flow(), at = lane(FOLLOWED); assert.ok(f.spoil());
  let most = 0, others = 0;
  for (let i = 0; i < 300 && !f.dead.length; i++) { f.step(1 / 30); most = Math.max(most, f.lanes[at]!.head - HOME[SHIPPING] - f.readers[SHIPPING]![at]!.done); others = Math.max(others, f.waiting(0)); }
  assert.equal(f.dead.length, 1); assert.equal(f.dead[0]!.attempts, 3);
  assert.ok(most >= 5 && others < 6, `${most} behind it, others ${others}`);
  f.run(4); assert.ok(f.waiting(SHIPPING) < 6);
  const before = [...f.total]; f.rate = 0; f.sendBack(); f.run(8);
  assert.equal(f.dead.length, 0); assert.ok(f.total[SHIPPING]! >= before[SHIPPING]!);
});
