// Reuse the real-server browser harness; no synthetic frames or proxy.
import assert from 'node:assert/strict';

export async function immediateLive(page, endpoint, bad, good, historical) {
  const result = await page.evaluate(async ({ endpoint, bad, good }) => {
    const { BoilStreamLiveConsumer, BoilStreamSnapshotConsumer, createLiveHistoryCoverage } = await import('/src/index.js');
    const rows = table => [...table.getChild('v')].map(value => value === null ? null : String(value));
    let starts = [], renewals = [], liveRows = [], refreshed = 0, renewed = false, during;
    const defaults = { getToken: () => good, maxRetries: 2, retryMinMs: 5, retryMaxMs: 20,
      ioTimeoutMs: 10000, onLiveStart() {}, onBatch() {}, onRefreshRequired() { refreshed++; } };
    const live = new BoilStreamLiveConsumer(endpoint, { ...defaults,
      getToken({ unauthorized }) { renewals.push(unauthorized); renewed ||= unauthorized; return renewed ? good : bad; },
      async onLiveStart(info) {
        starts.push({ previous: info.previousCursor, history: info.historyIncluded });
        await window.appendNative();
      },
      async onBatch(table) { during = live.cursor; liveRows.push(...rows(table)); await Promise.resolve(); live.close(); },
    });
    await live.run();
    const cursor = live.cursor;
    const resumed = new BoilStreamLiveConsumer(endpoint, { ...defaults, cursor,
      onLiveStart(info) { starts.push({ previous: info.previousCursor, history: info.historyIncluded }); resumed.close(); },
      onBatch() { throw new Error('new tail must not replay old batches'); },
    });
    await resumed.run();
    const old = cursor.slice(0, 3) + (cursor[3] === '0' ? '1' : '0') + cursor.slice(4);
    let staleError;
    const stale = new BoilStreamLiveConsumer(endpoint, { ...defaults, cursor: old,
      onLiveStart() { throw new Error('stale incarnation accepted'); },
    });
    try { await stale.run(); } catch (error) { staleError = error.code; }
    let historyRows = [], coveredLive;
    const history = new BoilStreamSnapshotConsumer(endpoint.replace('/stream/v3', '/stream/snapshot'), {
      getToken: () => good, maxRetries: 0, onSnapshotStart() {},
      onSnapshot(table) { historyRows.push(...rows(table)); },
      onSnapshotComplete(historyCursor, context) {
        coveredLive = createLiveHistoryCoverage(historyCursor, context.liveIdentity)(cursor);
        history.close();
      }, onSnapshotDiscard() {},
      onBatch() { throw new Error('unexpected history tail'); }, onRefreshRequired() { throw new Error('history failed'); },
    });
    await history.run();
    return { starts, renewals, liveRows, during, cursor, resumed: resumed.cursor,
      staleError, staleCursor: stale.cursor, refreshed, historyRows, coveredLive };
  }, { endpoint, bad, good });
  assert.deepEqual(result.renewals, [false, true]);
  assert.deepEqual(result.liveRows, ['23']);
  assert.equal(result.during, undefined);
  assert.match(result.cursor, /^l1\./);
  assert.deepEqual(result.starts, [{ previous: undefined, history: false }, { previous: result.cursor, history: false }]);
  assert.equal(result.resumed, result.cursor);
  assert.equal(result.staleError, 'refresh_required');
  assert.equal(result.staleCursor, undefined); assert.equal(result.refreshed, 1);
  assert.deepEqual(result.historyRows.sort(), [...historical, '23'].sort());
  assert.equal(result.coveredLive, true, 'exact committed history must cover the previously delivered live batch');
  return 4;
}
