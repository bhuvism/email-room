import assert from 'node:assert/strict';
import { test } from 'node:test';
import { isAwake } from './sleep-gate.ts';

test('awake for the first 15 minutes of every hour', () => {
  const minutes = Array.from({ length: 24 * 60 }, (_, i) => i);
  const awake = minutes.filter((m) => isAwake(Date.UTC(2026, 11, 26, 0, m)));
  assert.equal(awake.length, 24 * 15);
  assert.ok(awake.every((m) => m % 60 < 15));
  assert.ok(isAwake(Date.UTC(2026, 11, 26, 9, 14, 59)));
  assert.ok(!isAwake(Date.UTC(2026, 11, 26, 9, 15, 0)));
});
