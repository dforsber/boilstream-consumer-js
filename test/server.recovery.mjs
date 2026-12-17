// Failure/recovery cases over the actual server. The proxy only interrupts or
// withholds real responses; it never invents SSE frames or cursor acknowledgments.
import assert from 'node:assert/strict';

export async function recovery(page, endpoint, token, requests, setFault) {
  await page.exposeFunction('setProxyFault', setFault);
  const baseline = await page.evaluate(async ({ endpoint, token }) => {
    const { BoilStreamSnapshotConsumer: Consumer } = await import('/src/index.js');
    window.Consumer = Consumer;
    window.options = {
      getToken: () => token, onSnapshotStart() {}, onSnapshot() {}, onSnapshotComplete() {},
      onSnapshotDiscard() {}, onBatch() {}, onRefreshRequired() {},
      retryMinMs: 10, retryMaxMs: 20, maxRetries: 2, ioTimeoutMs: 1000,
    };
    const rows = [];
    const c = new Consumer(endpoint, { ...window.options,
      onSnapshot: table => rows.push(...[...table.getChild('v')].map(v => v === null ? null : String(v))),
      onSnapshotComplete: () => c.close(),
    });
    await c.run();
    return { rows, cursor: c.cursor };
  }, { endpoint, token });
  assert.deepEqual(baseline.rows.slice().sort(), [null, '11', '11', '9007199254740993'].sort());
  assert.match(baseline.cursor, /^r1\./);

  // Cut the finite response after schema. Insert while the stream is down.
  // Recovery must discard the provisional state and include the new row,
  // even when nothing else arrives on the live channel.
  let start = requests.length;
  setFault('disconnect-schema');
  const recovered = await page.evaluate(async endpoint => {
    let schemas = 0, snapshots = 0, discards = 0, refreshed = 0, duringCommit;
    let rows = [];
    const c = new window.Consumer(endpoint, { ...window.options,
      onSnapshotStart() { snapshots++; rows = []; }, onRefreshRequired() { refreshed++; },
      onSchema() { schemas++; },
      async onSnapshotDiscard() { discards++; await window.appendNative(); },
      onSnapshot(table) { rows.push(...[...table.getChild('v')].map(v => v === null ? null : String(v))); },
      async onSnapshotComplete() { duringCommit = c.cursor; await Promise.resolve(); },
    });
    await c.run();
    return { rows, cursor: c.cursor, schemas, snapshots, discards, refreshed, duringCommit };
  }, endpoint);
  assert.deepEqual(recovered.rows.sort(), [...baseline.rows, '23'].sort());
  assert.equal(recovered.schemas, 2); assert.equal(recovered.snapshots, 2);
  assert.equal(recovered.discards, 1); assert.equal(recovered.refreshed, 0);
  assert.equal(recovered.duringCommit, undefined);
  assert.notEqual(recovered.cursor, baseline.cursor);
  assert.deepEqual(requests.slice(start).map(r => r.cursor), [undefined, undefined]);

  // Both transport loss and a proxy that flushes headers but buffers the entire
  // body must exhaust a fixed retry budget. Neither may reset it on each schema.
  for (const fault of ['disconnect-schema-always', 'stall-body']) {
    start = requests.length;
    setFault(fault);
    const exhausted = await page.evaluate(async ({ endpoint, stall }) => {
      let tokens = 0, schemas = 0, snapshots = 0, discards = 0, rows = 0, refreshed = 0, error;
      const c = new window.Consumer(endpoint, { ...window.options, ioTimeoutMs: stall ? 200 : 2000,
        getToken: args => { tokens++; return window.options.getToken(args); },
        onSchema() { schemas++; }, onSnapshotStart() { snapshots++; }, onSnapshotDiscard() { discards++; }, onSnapshot(table) { rows += table.numRows; },
        onRefreshRequired() { refreshed++; },
      });
      try { await c.run(); } catch (e) { error = e.code; }
      return { tokens, schemas, snapshots, discards, rows, refreshed, error, cursor: c.cursor };
    }, { endpoint, stall: fault === 'stall-body' });
    // A browser may withhold the response until its first byte. On a
    // body stall, only attempts whose headers became visible can stage.
    const { snapshots, discards, ...outcome } = exhausted;
    if (fault === 'stall-body') assert.ok(snapshots >= 0 && snapshots <= 3);
    else assert.equal(snapshots, 3);
    assert.equal(discards, snapshots, 'every provisional read must be discarded');
    assert.deepEqual(outcome, { tokens: 3, schemas: fault === 'stall-body' ? 0 : 3,
      rows: 0, refreshed: 0, error: 'retry_exhausted', cursor: undefined });
    assert.deepEqual(requests.slice(start).map(r => r.cursor), Array(3).fill(undefined));
  }

  // Close the live subscription from its first awaited callback while idle.
  start = requests.length;
  setFault('none');
  const disposed = await page.evaluate(async endpoint => {
    const { BoilStreamLiveConsumer } = await import('/src/index.js');
    let ready = 0, rows = 0, refreshed = 0, tokens = 0;
    const c = new BoilStreamLiveConsumer(endpoint.replace('/stream/snapshot', '/stream/v3'), {
      ...window.options,
      getToken: args => { tokens++; return window.options.getToken(args); },
      async onLiveStart() { ready++; await Promise.resolve(); c.close(); },
      onBatch(table) { rows += table.numRows; }, onRefreshRequired() { refreshed++; },
    });
    await c.run();
    return { ready, rows, refreshed, tokens, cursor: c.cursor };
  }, endpoint);
  assert.deepEqual(disposed, { ready: 1, rows: 0, refreshed: 0, tokens: 1, cursor: undefined });
  assert.deepEqual(requests.slice(start).map(r => r.cursor), [undefined]);
  assert.ok(requests.every(request => request.credential === 'good'));
  return 4;
}
