import { test } from 'node:test';
import assert from 'node:assert/strict';
import { canOpenStream, nextRequest } from '../src/native-h2-policy.js';
const limits = { maxStreams: 4, finiteReserve: 1 };
const state = overrides => ({ peerLimit: 4, active: 0, live: 0, originActive: 0, originLive: 0, ...overrides });

test('unknown/zero SETTINGS admit nothing; a one-stream peer reserves finite work', () => {
  for (const peerLimit of [undefined, 0]) {
    assert.equal(canOpenStream(state({ peerLimit }), false, limits), false);
    assert.equal(canOpenStream(state({ peerLimit }), true, limits), false);
  }
  assert.equal(canOpenStream(state({ peerLimit: 1 }), false, limits), true);
  assert.equal(canOpenStream(state({ peerLimit: 1 }), true, limits), false);
});
test('SETTINGS reductions cannot over-admit; draining sessions still count against the origin bound', () => {
  assert.equal(canOpenStream(state({ peerLimit: 1, active: 2 }), false, limits), false);
  assert.equal(canOpenStream(state({ live: 3, active: 3, originLive: 3, originActive: 3 }), true, limits), false);
  assert.equal(canOpenStream(state({ live: 3, active: 3, originLive: 3, originActive: 3 }), false, limits), true);
  assert.equal(canOpenStream(state({ originActive: 4 }), false, limits), false);
  assert.equal(canOpenStream(state({ originLive: 3, originActive: 3 }), true, limits), false);
});
test('finite requests bypass a blocked subscription without starving the oldest eligible subscription', () => {
  const queue = [{ longLived: true }, { longLived: false }, { longLived: true }];
  assert.equal(nextRequest(queue, state({ live: 3, active: 3, originLive: 3, originActive: 3 }), limits), 1);
  assert.equal(nextRequest(queue, state(), limits), 0);
  assert.equal(nextRequest(queue.slice(1), state(), limits), 0);
  assert.equal(nextRequest([queue[0], queue[2]], state(), limits), 0);
  assert.equal(nextRequest(queue, state({ active: 4 }), limits), -1);
});
