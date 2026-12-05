import assert from 'node:assert/strict';

export function assertTransportDisposed(pool) {
  const { counters, ...gauges } = pool.stats();
  assert.deepEqual(gauges, { origins: 0, sessions: 0, connecting: 0, accepting: 0,
    draining: 0, active: 0, pending: 0 });
  assert.equal(counters.sessionsCreated, counters.sessionsClosed);
  assert.equal(counters.streamsCreated, counters.streamsReleased);
}
