import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decide, IDLE_MS, queueDepth } from './queue-gate.ts';

const now = 1_000_000_000;
const state = { running: false, depth: 0 as number | null, idleSince: null as number | null, now };

test('starts only for work', () => {
  assert.equal(decide({ ...state, depth: 1 }).action, 'start');
  assert.equal(decide(state).action, 'none');
});

test('stops only after the whole idle time', () => {
  const first = decide({ ...state, running: true });
  assert.deepEqual(first, { action: 'none', idleSince: now });
  assert.equal(decide({ ...state, running: true, idleSince: now - IDLE_MS + 1 }).action, 'none');
  assert.equal(decide({ ...state, running: true, idleSince: now - IDLE_MS }).action, 'stop');
});

test('new work resets the idle time', () => {
  assert.deepEqual(decide({ ...state, running: true, depth: 2, idleSince: now - IDLE_MS }), { action: 'none', idleSince: null });
});

test('an unreadable queue counts as work', () => {
  assert.equal(decide({ ...state, depth: null }).action, 'start');
  assert.equal(decide({ ...state, running: true, depth: null, idleSince: 1 }).action, 'none');
});

test('adds up waiting, in-flight and delayed messages, and rejects bad replies', async () => {
  const q = { url: 'https://sqs.ap-south-1.amazonaws.com/1/q', region: 'ap-south-1', accessKeyId: 'a', secretAccessKey: 'b' };
  const reply = (body: unknown, status = 200) => (async () => Response.json(body, { status })) as typeof fetch;
  const Attributes = { ApproximateNumberOfMessages: '2', ApproximateNumberOfMessagesNotVisible: '1', ApproximateNumberOfMessagesDelayed: '0' };
  assert.equal(await queueDepth(q, reply({ Attributes })), 3);
  await assert.rejects(queueDepth(q, reply({}, 403)));
  await assert.rejects(queueDepth(q, reply({})));
});
