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
    : { 'content-type': 'text/event-stream', 'x-boilstream-sse-version': '1' };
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
    client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({ format,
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

test('private snapshot failures discard staged data and never acknowledge partial application', async () => {
  for (const failAt of ['snapshot', 'complete']) {
    let discards = 0, refreshed = 0;
    const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({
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
    [[events[0], ['timing', JSON.stringify({ version: 1, cursor: next, samples: [] })]], ready],
  ]) {
    let applied = 0;
    const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({ serverTiming: true,
      fetch: async () => response(wire, 'binary', header), onBatch() { applied++; },
    }));
    await assert.rejects(client.run()); assert.equal(applied, 0); assert.equal(client.cursor, undefined);
  }
  for (const cursor of [cut + '=', cut.slice(0, -1), cut + 'A', ready, cut + '\n']) {
    assert.throws(() => new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({ cursor })),
      { code: 'invalid_cursor' });
  }
});

test('snapshot acknowledgement waits for authenticated coverage and discards on refusal', async () => {
  for (const status of [200, 403]) {
    let client, checks = 0, discarded = 0, applied = 0;
    const marker = `g1l.${Buffer.alloc(37, 4).toString('base64url')}`;
    client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({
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


test('finite reads reject replay and durable cursor callbacks before credentials', () => {
  for (const extra of [{cursor: cut}, {cursor: 'r1.old'}, {getResumeCursor: () => cut}]) {
    assert.throws(() => new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot',
      options({...extra, getToken(){assert.fail('requested credential');}})),
      { code: extra.cursor ? 'invalid_cursor' : 'invalid_options' });
  }
});

test('retry restarts the entire finite snapshot and discards incomplete rows', async () => {
  const calls = [];
  let attempts = 0;
  const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({
    maxRetries:1, retryMinMs:1, retryMaxMs:1,
    fetch: async (_url, init) => {
      assert.equal(new Headers(init.headers).get('last-event-id'), null);
      return response(++attempts === 1 ? events.slice(0,2) : events);
    },
    onSnapshotStart(){ calls.push('begin'); },
    onSnapshot(){ calls.push('rows'); },
    onSnapshotDiscard(){ calls.push('discard'); },
    onSnapshotComplete(cursor){ assert.equal(cursor, cut); calls.push('commit'); }
  }));
  await client.run();
  assert.deepEqual(calls, ['begin','rows','discard','begin','rows','commit']);
  assert.equal(client.cursor, cut);
});

test('coverage reuses only the in-progress snapshot cut and rediscovers on 421', async () => {
  const seed = 'https://seed.invalid', owner = 'https://owner.invalid', calls = [];
  let comparisons = 0;
  const client = new BoilStreamSnapshotConsumer(seed + '/stream/snapshot', options({
    maxRetries: 1, retryMinMs: 1, retryMaxMs: 1, ownerRouting: { allowedOrigins: [owner] },
    fetch: async url => {
      calls.push(url);
      if (url.endsWith('/owner')) return Response.json({ protocol: 'boilstream-http-stream-route-v1', endpoint: owner });
      if (url.endsWith('/snapshot')) return response(events);
      return ++comparisons === 1 ? new Response(null, { status: 421 }) : Response.json({ covered: [] });
    },
    async onSnapshotComplete(cursor) {
      assert.deepEqual(await client.compareCoverage(cursor, []), []);
      assert.deepEqual(await client.compareCoverage(next, []), []);
    },
  }));
  await client.run();
  await client.compareCoverage(cut, []);
  const probe = seed + '/stream/owner', compare = owner + '/stream/coverage';
  assert.deepEqual(calls, [probe, owner + '/stream/snapshot', compare, probe, compare, probe, compare, probe, compare]);
});

test('finite delta requires the exact owner and an explicit private version, v1 replaces', async () => {
  for (const format of ['binary', 'sse']) for (const version of ['1-delta','1']) {
    const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({
      format, snapshotAfter: { owner: 'https://owner.invalid', cursor: next },
      ownerRouting: { allowedOrigins: ['https://owner.invalid'], initialOwner: 'https://owner.invalid' },
      fetch: async (_url, init) => {
        assert.equal(new Headers(init.headers).get('x-boilstream-snapshot-after'), next);
        const r = response(events, format);
        r.headers.set(format === 'binary' ? 'x-boilstream-stream-version' : 'x-boilstream-sse-version', version);
        return r;
      },
      onSnapshotStart(info) { assert.equal(info.after, version === '1-delta' ? next : undefined); },
      onSnapshotComplete(cursor, {ownerOrigin}) {
        assert.equal(cursor, cut);
        assert.equal(ownerOrigin, 'https://owner.invalid');
      },
    }));
    await client.run();
    assert.equal(client.cursor, cut);
  }
});
test('refuses unsolicited deltas and never offers a cut to another owner', async () => {
  for (const owner of [undefined, 'https://other.invalid']) {
    let started = false;
    const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({
      snapshotAfter: owner && { owner, cursor: next },
      fetch: async (_url, init) => {
        assert.equal(new Headers(init.headers).has('x-boilstream-snapshot-after'), false);
        const r = response(events);
        r.headers.set('x-boilstream-stream-version','1-delta');
        return r;
      },
      onSnapshotStart() { started = true; },
    }));
    await assert.rejects(client.run());
    assert.equal(started, false);
    assert.equal(client.cursor, undefined);
  }
});

test('an interrupted delta stages nothing on retry, even after a complete batch', async () => {
  const calls = [];
  let attempt = 0;
  const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({
    maxRetries: 1, retryMinMs: 1, retryMaxMs: 1,
    snapshotAfter: { owner: 'https://owner.invalid', cursor: next },
    fetch: async (_url, init) => {
      const first = attempt++ === 0;
      assert.equal(new Headers(init.headers).get('x-boilstream-snapshot-after'), first ? next : null);
      const r = response(first ? events.slice(0, 2) : events);
      if (first) r.headers.set('x-boilstream-stream-version', '1-delta');
      return r;
    },
    onSnapshotStart({ after }) { calls.push(after === next ? 'merge' : 'replace'); },
    onSnapshotDiscard() { calls.push('discard'); },
    onSnapshotComplete() { calls.push('commit'); }
  }));
  await client.run();
  assert.deepEqual(calls, ['merge', 'discard', 'replace', 'commit']);
});

test('a retained-window reset drops the base once, a second refresh still fails closed', async () => {
  for (const resetAgain of [false, true]) {
    const calls = [];
    let request = 0;
    const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', options({
      maxRetries: 3, retryMinMs: 1, retryMaxMs: 1,
      snapshotAfter: { owner: 'https://owner.invalid', cursor: next },
      fetch: async (_url, init) => {
        const first = request++ === 0;
        assert.equal(new Headers(init.headers).get('x-boilstream-snapshot-after'), first ? next : null);
        const r = response(first || resetAgain ? [['refresh-required']] : events);
        if (first) r.headers.set('x-boilstream-stream-version', '1-delta');
        return r;
      },
      onSnapshotStart({ after }) { calls.push(after ? 'merge' : 'replace'); },
      onSnapshotDiscard() { calls.push('discard'); },
      onSnapshotComplete() { calls.push('complete'); },
    }));
    if (resetAgain) await assert.rejects(client.run(), { code: 'refresh_required' });
    else await client.run();
    assert.deepEqual(calls, ['merge', 'discard', 'replace', resetAgain ? 'discard' : 'complete']);
    assert.equal(client.cursor, resetAgain ? undefined : cut);
  }
});
