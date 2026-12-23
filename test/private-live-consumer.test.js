import test from 'node:test';
import assert from 'node:assert/strict';
import { tableFromArrays, tableToIPC } from 'apache-arrow';
import { BoilStreamLiveConsumer, BoilStreamSnapshotConsumer, createLiveHistoryCoverage } from '../src/index.js';
import { binaryEvent, binaryHeaders } from './binary-wire.js';

// Opaque syntax fixtures, not a substitute for the server's AEAD/security tests.
const marker = (kind, byte) => `g1${kind}.${Buffer.alloc(37, byte).toString('base64url')}`;
const ready = marker('i', 1), batch = marker('l', 2), previous = marker('l', 3);
const rawReady = `l1.${'07'.repeat(16)}.${'1'.padStart(16, '0')}.${'13'.padStart(16, '0')}.3.${'0'.repeat(16)}`;
const rawBatch = rawReady.replace('.3.0000000000000000', '.0.0000000000000007');
const table = tableFromArrays({ value: BigInt64Array.from([107n, 107n]) });
const data = tableToIPC(table, 'stream'), schema = tableToIPC(table.slice(0, 0), 'stream');
const options = overrides => ({ getToken: () => 'a'.repeat(64), maxRetries: 0,
  onLiveStart() {}, onBatch() {}, onRefreshRequired() {}, ...overrides });
function response(events, format = 'binary', header = ready, split = 17) {
  const wire = format === 'binary'
    ? Buffer.concat(events.map(([kind, body, cursor]) => binaryEvent(kind, body, cursor)))
    : Buffer.from(events.map(([kind, body, cursor]) => `event: ${kind}\n${cursor ? `id: ${cursor}\n` : ''}data: ${
      body instanceof Uint8Array ? Buffer.from(body).toString('base64') : body ?? '{}'}\n\n`).join(''));
  let offset = 0;
  const headers = format === 'binary' ? { ...binaryHeaders, 'x-boilstream-stream-version': '3' }
    : { 'content-type': 'text/event-stream', 'x-boilstream-sse-version': '3' };
  if (header !== null) headers['x-boilstream-live-identity'] = header;
  return new Response(new ReadableStream({ pull(controller) {
    if (offset === wire.length) { controller.close(); return; }
    const end = Math.min(offset + split, wire.length);
    controller.enqueue(wire.subarray(offset, end)); offset = end;
  } }), { headers });
}
const events = [['live-ready', null, ready], ['schema', schema], ['batch', data, batch]];

test('private live markers stay opaque and commit only after successful async callbacks', async () => {
  for (const format of ['binary', 'sse']) for (const split of [1, 17, 100000]) {
    let client, starts = 0;
    client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({ format,
      fetch: async () => response(events, format, ready, split),
      onLiveStart(info) { starts++; assert.equal(info.cursor, ready); assert.equal(info.historyIncluded, false); },
      async onBatch(table, cursor) {
        assert.equal(client.cursor, undefined); assert.equal(cursor, batch);
        assert.deepEqual([...table.getChild('value')], [107n, 107n]);
        await Promise.resolve(); client.close();
      }, onRefreshRequired() {},
    }));
    await client.run(); assert.equal(starts, 1); assert.equal(client.cursor, batch);
  }
});

test('private reconnect sends the exact applied marker and accepts a fresh authenticated ready nonce', async () => {
  let client;
  client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({ cursor: previous,
    fetch: async (_url, init) => {
      assert.equal(init.headers['Last-Event-ID'], previous);
      return response([events[0]]);
    },
    onLiveStart(info) { assert.equal(info.previousCursor, previous); client.close(); },
  }));
  await client.run(); assert.equal(client.cursor, previous);
});

test('a failed private batch callback cannot leave a resumable partial application view', async () => {
  let refreshed = 0;
  const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({ cursor: previous,
    fetch: async () => response(events),
    async onBatch() { await Promise.resolve(); throw new Error('partial application failure'); },
    onRefreshRequired() { refreshed++; },
  }));
  await assert.rejects(client.run(), { code: 'application_failed' });
  assert.equal(client.cursor, undefined); assert.equal(client.schema, null); assert.equal(refreshed, 1);
});

test('private live refuses missing or mismatched bindings, mode mixing and ready markers as batches', async () => {
  for (const [wire, header] of [
    [events, null], [events, marker('i', 9)], [events, rawReady],
    [[events[0], events[1], ['batch', data, rawBatch]], ready],
    [[events[0], events[1], ['batch', data, ready]], ready],
    [[['live-ready', null, rawReady], events[1], ['batch', data, batch]], rawReady],
  ]) {
    let applied = 0, refreshed = 0;
    const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      fetch: async () => response(wire, 'binary', header),
      onBatch() { applied++; }, onRefreshRequired() { refreshed++; },
    }));
    await assert.rejects(client.run());
    assert.equal(applied, 0); assert.equal(refreshed, 1); assert.equal(client.cursor, undefined);
  }
});

test('governed streams reject physical timing even when diagnostics were requested', async () => {
  const timing = JSON.stringify({ version: 2, cursor: batch,
    samples: [{ row_start: 0, rows: 2, ingress_to_live_enqueue_us: 10, pipeline_us: [1, 2, 3, 4] }] });
  const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({ serverTiming: true,
    fetch: async () => response([events[0], events[1], ['timing', timing], events[2]]),
    onBatch: () => assert.fail('physical timing was accepted'),
  }));
  await assert.rejects(client.run(), { code: 'invalid_timing' });
});

test('private cursor kinds, lengths and local coverage claims cannot be confused', () => {
  for (const cursor of [ready, batch + '=', batch.slice(0, -1), batch + 'A', 'g2l.' + batch.slice(4), batch + '\n', rawBatch + '\n', rawReady + '\n']) {
    assert.throws(() => new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({ cursor })),
      { code: 'invalid_cursor' });
  }
  const raw = Buffer.alloc(58); raw.writeBigUInt64BE(1n, 16);
  assert.throws(() => createLiveHistoryCoverage(`r1.${raw.toString('base64url')}`, ready), TypeError);
});


test('private history refuses a raw completion cursor', async () => {
  const raw = Buffer.alloc(58); raw.writeBigUInt64BE(1n, 16);
  const cursor = `r1.${raw.toString('base64url')}`;
  let completed = 0;
  const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', {
    getToken: () => 'a'.repeat(64), maxRetries: 0,
    fetch: async () => {
      const res = response([['schema', schema], ['snapshot', data], ['snapshot-complete', null, cursor]]);
      res.headers.set('x-boilstream-stream-version', '1'); return res;
    },
    onSnapshotStart() {}, onSnapshot() {}, onSnapshotDiscard() {},
    onSnapshotComplete() { completed++; }, onBatch() {}, onRefreshRequired() {},
  });
  await assert.rejects(client.run(), { code: 'invalid_snapshot' });
  assert.equal(completed, 0); assert.equal(client.cursor, undefined);
});


test('governed live exposes validated binary IPC but does not manufacture it for SSE', async () => {
  for (const format of ['binary','sse']) {
    let client, seen=0;
    client=new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      format, fetch:async()=>response(events,format),
      onBatch(t,id,context) {
        assert.equal(id,batch); assert.equal(t.numRows,2);
        if (format==='binary') assert.deepEqual(context.arrowIPC,data);
        else assert.equal(context.arrowIPC,undefined);
        seen++; client.close();
      },
    }));
    await client.run(); assert.equal(seen,1);
  }
});


test('live-only subscriptions reject durable replay callbacks', () => {
  assert.throws(()=>new BoilStreamLiveConsumer('https://owner.invalid/stream/v3',options({
    getResumeCursor:()=>batch,
  })),{code:'invalid_options'});
});

test('applied snapshots restore a quiet tail budget even before the first live schema', async () => {
  for (const format of ['binary', 'sse']) {
    let calls = 0;
    const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      format, maxRetries: 1, retryMinMs: 1, retryMaxMs: 1,
      // Production only emits a schema with the first visible live batch.
      fetch: async () => response(events.slice(0, 1), format),
      onLiveStart(info) {
        if (++calls === 4) return client.close();
        if (calls <= 2) info.markSnapshotApplied?.();
      },
    }));
    // Each acknowledged rebuild earns one retry. A third, empty attempt exhausts it.
    await assert.rejects(client.run(), { code: 'retry_exhausted' });
    assert.equal(calls, 3);
    assert.equal(client.cursor, undefined);
  }
});

test('stale acknowledgements and unaided admissions cannot extend the retry budget', async () => {
  for (const missingSchema of [false, true]) {
    let calls = 0, previousAck;
    const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      maxRetries: 1, retryMinMs: 1, retryMaxMs: 1,
      fetch: async () => response(events.slice(0, missingSchema ? 1 : 2)),
      onLiveStart(info) {
        if (++calls > 3) return client.close();
        previousAck?.();
        previousAck = info.markSnapshotApplied;
      },
    }));
    await assert.rejects(client.run(), { code: 'retry_exhausted' });
    assert.equal(calls, 2);
    assert.equal(client.cursor, undefined);
  }
});

test('cache work belongs to one admitted tail and cannot publish after reconnect or logout', async () => {
  const admissions = [], pending = [], painted = [];
  const page = Promise.withResolvers();
  let requests = 0, batches = 0;
  const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
    maxRetries: 1, retryMinMs: 1, retryMaxMs: 1,
    fetch: async () => response(++requests === 1 ? events.slice(0, 1) : events),
    onLiveStart({ signal }) {
      const index = admissions.push(signal);
      pending.push(page.promise.then(() => {
        if (!signal.aborted) painted.push(index);
      }));
    },
    async onBatch() {
      batches++;
      // The first page finishes late. Only the new admission may use it.
      page.resolve();
      await Promise.all(pending);
      client.close();
    },
  }));
  await client.run();
  assert.equal(batches, 1);
  assert.deepEqual(painted, [2]);
  assert.ok(admissions.every(s => s.aborted));
});

test('governed ready exposes only a valid optional changes-through receipt', async () => {
  const cut = 'g1r.' + 'A'.repeat(5918);
  for (const [header, expected] of [[cut, cut], [null, undefined], [batch, undefined]]) {
    let client;
    client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      fetch: async () => {
        const r = response([events[0]]);
        if (header) r.headers.set('X-BoilStream-Changes-Through', header);
        return r;
      },
      onLiveStart(info) { assert.equal(info.changesThrough, expected); client.close(); },
    }));
    await client.run();
  }
});
