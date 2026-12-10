import test from 'node:test';
import assert from 'node:assert/strict';
import { tableFromArrays, tableToIPC } from 'apache-arrow';
import { BoilStreamSnapshotConsumer, createLiveHistoryCoverage } from '../src/index.js';
import { binaryEvent, binaryHeaders } from './binary-wire.js';

// Syntax fixtures only; cryptographic binding is exercised by the server tests.
const ready = `g1i.${Buffer.alloc(37, 1).toString('base64url')}`;
const checkpoint = byte => `g1r.${Buffer.alloc(4438, byte).toString('base64url')}`;
const cut = checkpoint(2), next = checkpoint(3);
const table = tableFromArrays({ value: BigInt64Array.from([107n, 107n]) });
const data = tableToIPC(table, 'stream'), schema = tableToIPC(table.slice(0, 0), 'stream');
const options = overrides => ({ getToken: () => 'a'.repeat(64), maxRetries: 0,
  onSnapshotStart() {}, onSnapshot() {}, onSnapshotComplete() {}, onSnapshotDiscard() {},
  onBatch() {}, onRefreshRequired() {}, ...overrides });
function response(events, format = 'binary', header = ready, split = 17) {
  const wire = format === 'binary'
    ? Buffer.concat(events.map(([kind, body, cursor]) => binaryEvent(kind, body, cursor)))
    : Buffer.from(events.map(([kind, body, cursor]) => `event: ${kind}\n${cursor ? `id: ${cursor}\n` : ''}data: ${
      body instanceof Uint8Array ? Buffer.from(body).toString('base64') : body ?? '{}'}\n\n`).join(''));
  let offset = 0;
  const headers = format === 'binary' ? { ...binaryHeaders }
    : { 'content-type': 'text/event-stream', 'x-boilstream-sse-version': '2' };
  if (header !== null) headers['x-boilstream-live-identity'] = header;
  return new Response(new ReadableStream({ pull(controller) {
    if (offset === wire.length) { controller.close(); return; }
    const end = Math.min(offset + split, wire.length);
    controller.enqueue(wire.subarray(offset, end)); offset = end;
  } }), { headers });
}
const events = [['schema', schema], ['snapshot', data], ['snapshot-complete', null, cut]];

test('private snapshots stage and commit opaque coverage only after successful async callbacks', async () => {
  assert.equal(cut.length, 5922);
  for (const format of ['binary', 'sse']) for (const split of [1, 17, 100000]) {
    let client, starts = 0, rows = 0, completed = 0;
    client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v2', options({ format,
      fetch: async () => response(events, format, ready, split),
      onSnapshotStart(info) { starts++; assert.equal(info.governed, true); },
      onSnapshot(table) { rows += table.numRows; assert.equal(client.cursor, undefined); },
      async onSnapshotComplete(cursor, info) {
        completed++; assert.equal(cursor, cut); assert.equal(info.governed, true);
        assert.equal(info.liveIdentity, ready); assert.equal(client.cursor, undefined);
        assert.throws(() => createLiveHistoryCoverage(cursor, info.liveIdentity), TypeError);
        await Promise.resolve(); client.close();
      },
    }));
    await client.run();
    assert.deepEqual([starts, rows, completed], [1, 2, 1]); assert.equal(client.cursor, cut);
  }
});

test('private history resume preserves the exact applied checkpoint and waits for batch effects', async () => {
  let client;
  client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v2', options({ cursor: cut,
    fetch: async (_url, init) => {
      assert.equal(init.headers['Last-Event-ID'], cut);
      return response([['schema', schema, cut], ['batch', data, next]]);
    },
    onSnapshotStart: () => assert.fail('resume started a new snapshot'),
    async onBatch(table, cursor) {
      assert.equal(client.cursor, cut); assert.equal(cursor, next); assert.equal(table.numRows, 2);
      await Promise.resolve(); client.close();
    },
  }));
  await client.run(); assert.equal(client.cursor, next);
});

test('private snapshot failures discard staged data and never acknowledge partial application', async () => {
  for (const failAt of ['snapshot', 'complete']) {
    let discards = 0, refreshed = 0;
    const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v2', options({
      fetch: async () => response(events),
      onSnapshot() { if (failAt === 'snapshot') throw new Error('partial'); },
      async onSnapshotComplete() { if (failAt === 'complete') throw new Error('partial'); },
      onSnapshotDiscard() { discards++; }, onRefreshRequired() { refreshed++; },
    }));
    await assert.rejects(client.run(), { code: 'application_failed' });
    assert.equal(discards, 1); assert.equal(refreshed, 1); assert.equal(client.cursor, undefined);
  }
});

test('private history refuses mixed cursor modes, invalid lengths and physical timing', async () => {
  const raw = `r1.${Buffer.alloc(58).toString('base64url')}`;
  for (const [wire, header] of [
    [events, null], [events, `l1.${'0'.repeat(32)}.${'0'.repeat(16)}.${'0'.repeat(16)}.3.${'0'.repeat(16)}`],
    [[events[0], events[1], ['snapshot-complete', null, raw]], ready],
    [[events[0], ['snapshot', data, cut], events[2]], ready],
    [[...events, ['timing', JSON.stringify({ version: 1, cursor: next, samples: [] })]], ready],
  ]) {
    let applied = 0;
    const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v2', options({ serverTiming: true,
      fetch: async () => response(wire, 'binary', header), onBatch() { applied++; },
    }));
    await assert.rejects(client.run()); assert.equal(applied, 0); assert.equal(client.cursor, undefined);
  }
  for (const cursor of [cut + '=', cut.slice(0, -1), cut + 'A', ready, cut + '\n']) {
    assert.throws(() => new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v2', options({ cursor })),
      { code: 'invalid_cursor' });
  }
});

test('dynamic-policy refresh refusal drops the old cursor before any history can be applied', async () => {
  let refreshed = 0;
  const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v2', options({ cursor: cut,
    fetch: async () => response([['refresh-required', '']]),
    onSnapshotStart: () => assert.fail('refused resume started a view'),
    onBatch: () => assert.fail('refused resume returned data'), onRefreshRequired() { refreshed++; },
  }));
  await assert.rejects(client.run(), { code: 'refresh_required' });
  assert.equal(client.cursor, undefined); assert.equal(refreshed, 1);
});

test('snapshot acknowledgement waits for authenticated coverage and discards on refusal', async () => {
  for (const status of [200, 403]) {
    let client, checks = 0, discarded = 0, applied = 0;
    const marker = `g1l.${Buffer.alloc(37, 4).toString('base64url')}`;
    client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v2', options({
      fetch: async (url, init) => {
        if (url.endsWith('/stream/coverage')) {
          checks++;
          assert.equal(client.cursor, undefined);
          assert.deepEqual(JSON.parse(init.body), { history: cut, live: [marker] });
          return status === 200 ? Response.json({ covered: [true] }) : new Response(null, { status });
        }
        return response(events);
      },
      async onSnapshotComplete(cursor) {
        const covered = await client.compareCoverage(cursor, [marker]);
        assert.deepEqual(covered, [true]); assert.equal(client.cursor, undefined);
        applied++; client.close();
      },
      onSnapshotDiscard() { discarded++; },
    }));
    if (status === 200) {
      await client.run(); assert.equal(client.cursor, cut);
      assert.deepEqual([checks, discarded, applied], [1, 0, 1]);
    } else {
      await assert.rejects(client.run(), { code: 'application_failed' });
      assert.equal(client.cursor, undefined);
      assert.deepEqual([checks, discarded, applied], [1, 1, 0]);
    }
  }
});
