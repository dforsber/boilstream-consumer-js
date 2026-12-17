import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:https';
import { readFileSync } from 'node:fs';
import { once } from 'node:events';
import { setImmediate as turn } from 'node:timers/promises';
import { tableFromArrays, tableToIPC } from 'apache-arrow';
import { BoilStreamLiveConsumer, BoilStreamSnapshotConsumer, StreamError } from 'boilstream-consumer';

const TOKEN = 'a'.repeat(64), RENEWED = 'b'.repeat(64);
const table = tableFromArrays({ value: [11, null, 11] });
const ipc = Buffer.from(tableToIPC(table, 'stream')).toString('base64');
const schema = Buffer.from(tableToIPC(table.slice(0, 0), 'stream')).toString('base64');
const event = (kind, data = '', id) => `event: ${kind}\r\n${id === undefined ? '' : `id: ${id}\r\n`}data: ${data}\r\n\r\n`;
const initial = event('schema', schema) + event('snapshot', ipc) + event('snapshot-complete', '{}', 'r1.base');
const deferred = () => { let resolve; const promise = new Promise(r => { resolve = r; }); return { promise, resolve }; };
const defaults = overrides => ({
  format: 'sse', // Explicit legacy-wire coverage. Binary has its own framing tests.
  getToken: () => TOKEN, onSnapshotStart() {}, onSnapshot() {}, onSnapshotComplete() {},
  onSnapshotDiscard() {}, onBatch() {}, onRefreshRequired() {},
  retryMinMs: 1, retryMaxMs: 2, ioTimeoutMs: 1000, maxRetries: 2, ...overrides,
});
async function server(t, handle) {
  const requests = [], failures = [];
  const s = createServer({ cert: readFileSync(process.env.SSE_TEST_CERT), key: readFileSync(process.env.SSE_TEST_KEY) });
  const sockets = new Set();
  s.on('connection', socket => { sockets.add(socket); socket.on('close', () => sockets.delete(socket)); });
  s.on('request', (req, res) => {
    requests.push({ path: req.url, headers: req.headers });
    Promise.resolve().then(() => handle(req, res, requests.length)).catch(error => { failures.push(error); res.destroy(); });
  });
  s.listen(0, '127.0.0.1');
  await once(s, 'listening');
  t.after(async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise(resolve => s.close(resolve));
    assert.deepEqual(failures, []);
  });
  return { url: `https://127.0.0.1:${s.address().port}/stream/snapshot`, requests };
}
const headers = res => res.writeHead(200, { 'content-type': 'text/event-stream', 'x-boilstream-sse-version': '1' });

const liveHeaders = res => res.writeHead(200, { 'content-type': 'text/event-stream', 'x-boilstream-sse-version': '3' });
const identity = 'l1.' + '07'.repeat(16) + '.' + '1'.repeat(16) + '.' + '2'.repeat(16) + '.';
const ready = identity + '3.' + '0'.repeat(16);
const marker = n => identity + '0.' + String(n).padStart(16, '0');
const liveStart = event('live-ready', '{}', ready) + event('schema', schema);
function subscribe(url, options) {
  return new BoilStreamLiveConsumer(new URL('/stream/v3', url).href, {
    onLiveStart({ historyIncluded }) { assert.equal(historyIncluded, false); },
    onBatch() { assert.fail('unexpected live batch'); },
    ...options,
  });
}

if (process.env.SSE_TEST_UNTRUSTED) {
  test('Fetch snapshot refuses untrusted TLS without sending credentials', { timeout: 5000 }, async t => {
    const s = await server(t, () => assert.fail('untrusted HTTP reached server'));
    const c = new BoilStreamSnapshotConsumer(s.url, defaults({ maxRetries: 0 }));
    await assert.rejects(c.run(), { code: 'retry_exhausted' });
    assert.equal(s.requests.length, 0);
  });
} else {
  test('trusted HTTPS discovery moves owners and rejoins after 421 without replacing committed rows', { timeout: 5000 }, async t => {
    const applied = [], tokens = [];
    const first = await server(t, (_req, res) => {
      liveHeaders(res); res.end(liveStart + event('batch', ipc, marker(1)));
    });
    const second = await server(t, (_req, res, n) => {
      // Fetch may internally retry one 421 on a fresh connection. Refuse both
      // so the SDK's own bounded rediscovery path is exercised as well.
      if (n <= 2) { res.writeHead(421); res.end('wrong owner'); return; }
      liveHeaders(res); res.end(liveStart + event('batch', ipc, marker(2)));
    });
    const seed = await server(t, (req, res, n) => {
      assert.equal(req.url, '/stream/owner');
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ protocol: 'boilstream-http-stream-route-v1',
        endpoint: new URL(n === 1 ? first.url : second.url).origin }));
    });
    const c = subscribe(seed.url, defaults({
      ownerRouting: { allowedOrigins: [new URL(first.url).origin, new URL(second.url).origin] },
      getToken: context => { tokens.push(context.unauthorized); return TOKEN; },
      onSnapshot: rows => applied.push(...rows.getChild('value')),
      onBatch: (rows, cursor) => { applied.push(...rows.getChild('value')); if (cursor === marker(2)) c.close(); },
      onSnapshotDiscard: () => assert.fail('committed snapshot discarded'),
      onRefreshRequired: () => assert.fail('routing invalidated the view'),
    }));
    t.after(() => c.close());
    await c.run();
    assert.equal(c.cursor, marker(2));
    assert.deepEqual(applied, [11, null, 11, 11, null, 11]);
    assert.deepEqual(tokens, [false, false, false]);
    assert.ok(second.requests.length >= 2);
    assert.ok(second.requests.every(r => r.headers['last-event-id'] === marker(1)));
    assert.equal(seed.requests.length, 3);
    for (const r of [...seed.requests, ...first.requests, ...second.requests]) {
      assert.equal(r.headers.authorization, `Bearer ${TOKEN}`);
      assert.equal(r.headers.cookie, undefined);
    }
  });

  test('an untrusted discovered HTTPS origin receives no credentials', { timeout: 5000 }, async t => {
    const other = await server(t, () => assert.fail('untrusted owner was contacted'));
    const seed = await server(t, (_req, res) => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ protocol: 'boilstream-http-stream-route-v1', endpoint: new URL(other.url).origin }));
    });
    const c = new BoilStreamSnapshotConsumer(seed.url, defaults({ ownerRouting: { allowedOrigins: [] } }));
    await assert.rejects(c.run(), { code: 'invalid_owner_route' });
    assert.equal(other.requests.length, 0);
    assert.equal(seed.requests.length, 1);
  });

  const samples = [{row_start:0, rows:2, ingress_to_live_enqueue_us:12500, pipeline_us:[100,200,200,12000]},
    {row_start:2, rows:1, ingress_to_live_enqueue_us:1000, pipeline_us:[100,200,200,500]}];
  const timing = (overrides = {}) => event('timing', JSON.stringify({version:2,cursor:marker(1),samples,...overrides}));

  test('opt-in timing is associated with its batch and cannot commit ahead of the application', {timeout:5000}, async t => {
    const entered = deferred(), release = deferred(), contexts = [];
    const s = await server(t, (_req,res) => { liveHeaders(res); res.end(liveStart + timing() + event('batch',ipc,marker(1)) + event('batch',ipc,marker(2))); });
    const c = subscribe(s.url, defaults({serverTiming:true,
      onBatch: async (_table,id,context) => {
        contexts.push(context.serverTiming);
        if (id === marker(1)) { entered.resolve(); await release.promise; } else c.close();
      },
    }));
    t.after(() => c.close());
    const running = c.run(); await entered.promise;
    assert.equal(c.cursor,undefined); assert.deepEqual(contexts,[samples]);
    release.resolve(); await running;
    assert.deepEqual(contexts,[samples,undefined]); assert.equal(c.cursor,marker(2));
    assert.equal(s.requests[0].headers['x-boilstream-timing'],'1');
  });

  test('disconnect between timing and data rejoins with the last applied marker without stale metadata', {timeout:5000}, async t => {
    const s = await server(t, (_req,res,n) => {
      liveHeaders(res); res.end(n === 1 ? liveStart + timing() : liveStart + event('batch',ipc,marker(1)));
    });
    const c = subscribe(s.url, defaults({serverTiming:true,
      onBatch: (_table,_id,context) => { assert.equal(context.serverTiming,undefined); c.close(); },
    }));
    await c.run();
    assert.deepEqual(s.requests.map(r => r.headers['last-event-id']),[undefined,undefined]);
    assert.equal(c.cursor,marker(1));
  });

  for (const [label, frame, enabled = true] of [
    ['unsolicited',timing(),false],
    ['wrong cursor',timing({cursor:marker(9)})],
    ['overlap',timing({samples:[samples[0],{...samples[1],row_start:1}]})],
    ['out of range',timing({samples:[{...samples[0],rows:4}]})],
    ['negative',timing({samples:[{...samples[0],ingress_to_live_enqueue_us:-1}]})],
    ['zero rows',timing({samples:[{...samples[0],rows:0}]})],
    ['unsafe sum',timing({samples:[{...samples[0],ingress_to_live_enqueue_us:Number.MAX_SAFE_INTEGER+1}]})],
    ['too many samples',timing({samples:Array(65).fill(samples[0])})],
    ['oversized',event('timing',' '.repeat(24*1024+1))],
    ['malformed JSON',event('timing','{')],
    ['unexpected id',event('timing',JSON.stringify({version:2,cursor:marker(1),samples}),marker(1))],
    ['duplicate',timing()+timing()],
  ]) {
    test(`invalid timing ${label} fails closed before applying data`, {timeout:5000}, async t => {
      const s = await server(t, (_req,res) => { liveHeaders(res); res.end(liveStart + frame + event('batch',ipc,marker(1))); });
      const c = subscribe(s.url, defaults({serverTiming:enabled,
        onBatch: () => assert.fail('invalid timing delivered'),
      }));
      await assert.rejects(c.run(),{code:'invalid_timing'});
      assert.equal(c.cursor,undefined); assert.equal(s.requests.length,1);
      if (!enabled) assert.equal(s.requests[0].headers['x-boilstream-timing'],undefined);
    });
  }

  test('timing opt-in accepts older servers without diagnostics', {timeout:5000}, async t => {
    const s = await server(t, (_req,res) => { liveHeaders(res); res.end(liveStart + event('batch',ipc,marker(1))); });
    const c = subscribe(s.url, defaults({serverTiming:true,
      onBatch: (_table,_id,context) => { assert.equal(context.serverTiming,undefined); c.close(); },
    }));
    await c.run(); assert.equal(c.cursor,marker(1));
  });

  test('snapshot activation waits for local commit and finishes with no live subscription', {timeout:5000}, async t => {
    const entered = deferred(), release = deferred(), staged = [];
    const s = await server(t, (_req, res) => { headers(res); res.end(initial); });
    const c = new BoilStreamSnapshotConsumer(s.url, defaults({
      onSnapshot: rows => staged.push(...rows.getChild('value')),
      onSnapshotComplete: async () => { entered.resolve(); await release.promise; },
      onSnapshotDiscard: () => assert.fail('completed snapshot discarded'),
    }));
    const running = c.run();
    await entered.promise;
    assert.equal(c.cursor, undefined);
    assert.deepEqual(staged, [11, null, 11]);
    release.resolve();
    await running;
    assert.equal(c.cursor, 'r1.base');
    assert.equal(s.requests.length, 1);
    assert.equal(s.requests[0].path, '/stream/snapshot');
  });

  test('interrupted provisional snapshot restarts without a cursor and replaces staged rows', { timeout: 5000 }, async t => {
    let staged = [], active = [], starts = 0, discards = 0, commits = 0;
    const s = await server(t, (_req, res, n) => {
      headers(res);
      res.end(n === 1 ? event('schema', schema) + event('snapshot', ipc) + 'event: snapshot-complete\nid: r1.partial\ndata: {' : initial);
    });
    const c = new BoilStreamSnapshotConsumer(s.url, defaults({
      onSnapshotStart: () => { starts++; staged = []; },
      onSnapshot: rows => { staged.push(...rows.getChild('value')); },
      onSnapshotDiscard: () => { discards++; staged = []; },
      onSnapshotComplete: () => { commits++; active = staged; c.close(); },
    }));
    await c.run();
    assert.deepEqual([starts, discards, commits], [2, 1, 1]);
    assert.deepEqual(active, [11, null, 11]);
    assert.equal(c.cursor, 'r1.base');
    assert.deepEqual(s.requests.map(r => r.headers['last-event-id']), [undefined, undefined]);
  });

  test('401 obtains renewed header credentials without changing endpoint or cursor', { timeout: 5000 }, async t => {
    const renewals = [];
    const s = await server(t, (_req, res, n) => {
      if (n === 1) { res.writeHead(401); res.end('private response body'); return; }
      liveHeaders(res); res.end(liveStart + event('batch', ipc, marker(2)));
    });
    const c = subscribe(s.url, defaults({
      cursor: marker(1),
      getToken: ({ unauthorized }) => { renewals.push(unauthorized); return unauthorized ? RENEWED : TOKEN; },
      onSnapshotStart: () => assert.fail('resume started new snapshot'),
      onBatch: () => { c.close(); },
    }));
    await c.run();
    assert.deepEqual(renewals, [false, true]);
    assert.deepEqual(s.requests.map(r => r.headers.authorization), [`Bearer ${TOKEN}`, `Bearer ${RENEWED}`]);
    assert.deepEqual(s.requests.map(r => r.headers['last-event-id']), [marker(1), marker(1)]);
    assert.equal(c.cursor, marker(2));
  });

  for (const failure of ['commit', 'discard', 'refresh']) {
    test(`failed refresh ${failure} callback cannot activate or reuse a generation`, { timeout: 5000 }, async t => {
      let staged = [], active = [], discards = 0, refreshes = 0, batches = 0;
      const s = await server(t, (_req, res, n) => {
        headers(res);
        const interrupted = event('schema', schema) + event('snapshot', ipc) +
          event('refresh-required', '{"reason":"refresh_required"}') +
          event('snapshot-complete', '{}', 'r1.invalid');
        res.end((n === 1 && failure !== 'commit' ? interrupted : initial) +
          event('batch', ipc, 'r1.queued'));
      });
      const c = new BoilStreamSnapshotConsumer(s.url, defaults({
        onSnapshot: rows => { staged.push(...rows.getChild('value')); },
        onSnapshotComplete: async () => {
          assert.equal(c.cursor, undefined);
          await turn();
          throw new Error(TOKEN); // The application's transaction never commits.
        },
        onSnapshotDiscard: async () => {
          discards++; staged = [];
          assert.equal(c.cursor, undefined);
          assert.equal(c.schema, null);
          await turn();
          if (failure === 'discard') throw new Error(TOKEN);
        },
        onRefreshRequired: async () => {
          refreshes++;
          assert.equal(c.cursor, undefined);
          assert.equal(c.schema, null);
          await turn();
          if (failure === 'refresh') throw new Error(TOKEN);
        },
        onBatch: () => { batches++; },
      }));
      t.after(() => c.close());
      await assert.rejects(c.run(), error => error instanceof StreamError &&
        error.code === 'application_failed' && !error.message.includes(TOKEN));
      assert.deepEqual([discards, refreshes, batches, s.requests.length], [1, 1, 0, 1]);
      assert.deepEqual(staged, []);
      assert.deepEqual(active, []);
      assert.equal(c.cursor, undefined);
      assert.equal(c.schema, null);
      await assert.rejects(c.run(), { code: 'already_started' });
      assert.equal(s.requests.length, 1, 'failed generation must not reconnect');

      // Recovery is an explicit new generation. It requests a complete snapshot
      // without the failed cursor, retains duplicate/NULL rows and commits once.
      let commits = 0;
      const replacement = new BoilStreamSnapshotConsumer(s.url, defaults({
        onSnapshotStart: () => { staged = []; },
        onSnapshot: rows => { staged.push(...rows.getChild('value')); },
        onSnapshotComplete: async () => {
          assert.equal(replacement.cursor, undefined);
          await turn(); active = staged; commits++; replacement.close();
        },
        onSnapshotDiscard: () => assert.fail('replacement commit was discarded'),
        onBatch: () => assert.fail('queued data crossed explicit close'),
        onRefreshRequired: () => assert.fail('valid replacement failed'),
      }));
      t.after(() => replacement.close());
      await replacement.run();
      assert.equal(commits, 1);
      assert.deepEqual(active, [11, null, 11]);
      assert.equal(replacement.cursor, 'r1.base');
      assert.deepEqual(s.requests.map(r => r.headers['last-event-id']), [undefined, undefined]);
    });
  }

  test('persistent 401 has one renewal attempt and terminal state invalidation', { timeout: 5000 }, async t => {
    let refreshed = 0;
    const s = await server(t, (_req, res) => { res.writeHead(401); res.end(TOKEN); });
    const c = subscribe(s.url, defaults({ cursor: marker(1), maxRetries: 8, onRefreshRequired: () => { refreshed++; } }));
    await assert.rejects(c.run(), error => error instanceof StreamError && error.code === 'authentication_failed' && !error.message.includes(TOKEN));
    assert.equal(s.requests.length, 2);
    assert.equal(refreshed, 1);
    assert.equal(c.cursor, undefined);
  });

  const failures = [
    ['protocol_mismatch', res => { res.writeHead(200, { 'content-type': 'text/event-stream' }); res.end(initial); }],
    ['http_refused', res => { res.writeHead(403); res.end(TOKEN); }],
    ['invalid_snapshot', res => { headers(res); res.end(event('schema', schema) + event('snapshot', ipc, 'r1.early')); }],
    ['invalid_schema', res => { headers(res); res.end(event('schema', ipc)); }],
    ['invalid_arrow', res => { headers(res); res.end(event('schema', schema) + event('snapshot', 'invalid-arrow')); }],
    ['invalid_batch', res => { headers(res); res.end(event('schema', schema) + event('batch', ipc, 'r1.early')); }],
    ['refresh_required', res => { headers(res); res.end(event('refresh-required', 'malformed') + initial); }],
  ];
  for (const [code, respond] of failures) {
    test(`snapshot ${code} fails closed without retry or activation`, { timeout: 5000 }, async t => {
      let refreshed = 0;
      const s = await server(t, (_req, res) => respond(res));
      const c = new BoilStreamSnapshotConsumer(s.url, defaults({
        onSnapshotComplete: () => assert.fail('invalid stream activated'),
        onBatch: () => assert.fail('invalid stream applied data'),
        onRefreshRequired: () => { refreshed++; },
      }));
      await assert.rejects(c.run(), { code });
      assert.equal(s.requests.length, 1);
      assert.equal(refreshed, 1);
      assert.equal(c.cursor, undefined);
    });
  }

  test('application failure suppresses already queued batches and clears resume state', { timeout: 5000 }, async t => {
    let calls = 0, refreshed = 0;
    const s = await server(t, (_req, res) => { liveHeaders(res); res.end(liveStart + event('batch', ipc, marker(1)) + event('batch', ipc, marker(2))); });
    const c = subscribe(s.url, defaults({
      onBatch: async () => { calls++; await turn(); throw new Error(TOKEN); },
      onRefreshRequired: () => { refreshed++; },
    }));
    await assert.rejects(c.run(), error => error.code === 'application_failed' && !error.message.includes(TOKEN));
    assert.deepEqual([calls, refreshed, s.requests.length], [1, 1, 1]);
    assert.equal(c.cursor, undefined);
  });

  test('closing inside a failing commit does not hide application failure', { timeout: 5000 }, async t => {
    let refreshed = 0;
    const s = await server(t, (_req, res) => { liveHeaders(res); res.end(liveStart + event('batch', ipc, marker(1))); });
    const c = subscribe(s.url, defaults({
      onBatch: async () => { c.close(); throw new Error(TOKEN); },
      onRefreshRequired: () => { refreshed++; },
    }));
    await assert.rejects(c.run(), { code: 'application_failed' });
    assert.equal(c.cursor, undefined);
    assert.equal(refreshed, 1);
  });

  test('close waits for the in-flight commit and suppresses queued data', { timeout: 5000 }, async t => {
    const applying = deferred(), committed = deferred();
    let calls = 0, settled = false;
    const s = await server(t, (_req, res) => { liveHeaders(res); res.end(liveStart + event('batch', ipc, marker(1)) + event('batch', ipc, marker(2))); });
    const c = subscribe(s.url, defaults({
      onBatch: async (_table, _cursor, { signal }) => {
        calls++; applying.resolve(); await committed.promise;
        assert.equal(signal.aborted, true);
      },
      onRefreshRequired: () => assert.fail('explicit close invalidated committed data'),
    }));
    const running = c.run().finally(() => { settled = true; });
    await applying.promise;
    c.close(); await turn();
    assert.equal(settled, false);
    assert.equal(c.cursor, undefined);
    committed.resolve(); await running;
    assert.equal(c.cursor, marker(1));
    assert.equal(calls, 1);
    assert.equal(s.requests.length, 1);
  });

  test('503 retries preserve committed state and bounded hints without activating a snapshot', { timeout: 5000 }, async t => {
    const s = await server(t, (_req, res, n) => {
      if (n === 1) { res.writeHead(503, { 'retry-after': '99999999999' }); res.end(TOKEN); return; }
      liveHeaders(res); res.end(liveStart + event('batch', ipc, marker(2)));
    });
    const c = subscribe(s.url, defaults({
      cursor: marker(1), onSnapshotStart: () => assert.fail('resume activated snapshot'),
      onBatch: () => { c.close(); },
    }));
    await c.run();
    assert.equal(c.cursor, marker(2));
    assert.deepEqual(s.requests.map(r => r.headers['last-event-id']), [marker(1), marker(1)]);
  });

  for (const interruption of ['eof', '503']) {
    test(`${interruption} retry exhaustion retains the applied view and rejoins in a new consumer`, { timeout: 5000 }, async t => {
      const active = [];
      let snapshots = 0, refreshed = 0, discarded = 0, recovery = false;
      const s = await server(t, (_req, res, n) => {
        if (n > 1 && !recovery && interruption === '503') {
          res.writeHead(503); res.end(); return;
        }
        liveHeaders(res);
        res.end(n === 1 ? liveStart + event('batch', ipc, marker(1))
          : liveStart + (recovery
            ? event('batch', ipc, marker(2))
            : 'event: batch\nid: r1.incomplete\ndata: {'));
      });
      const options = defaults({
        maxRetries: 1,
        onSnapshotStart: () => { snapshots++; },
        onSnapshot: rows => active.push(...rows.getChild('value')),
        onBatch: rows => active.push(...rows.getChild('value')),
        onSnapshotDiscard: () => { discarded++; },
        onRefreshRequired: () => { refreshed++; active.length = 0; },
      });
      const c = subscribe(s.url, options);
      await assert.rejects(c.run(), { code: 'retry_exhausted' });
      assert.equal(c.cursor, marker(1));
      assert.ok(c.schema);
      assert.deepEqual(active, [11, null, 11]);
      assert.deepEqual([snapshots, discarded, refreshed], [0, 0, 0]);
      assert.deepEqual(s.requests.map(r => r.headers['last-event-id']), [undefined, marker(1)]);
      recovery = true;
      const next = subscribe(s.url, {
        ...options, cursor: c.cursor,
        onBatch: rows => { active.push(...rows.getChild('value')); next.close(); },
      });
      await next.run();
      assert.equal(next.cursor, marker(2));
      assert.deepEqual(active, [11, null, 11, 11, null, 11]);
      assert.deepEqual([snapshots, discarded, refreshed], [0, 0, 0]);
      assert.equal(s.requests[2].headers['last-event-id'], marker(1));
    });
  }

  test('retry exhaustion discards provisional snapshots without declaring a replay gap', { timeout: 5000 }, async t => {
    let staged = [], discarded = 0, refreshed = 0;
    const s = await server(t, (_req, res) => {
      headers(res); res.end(event('schema', schema) + event('snapshot', ipc));
    });
    const c = new BoilStreamSnapshotConsumer(s.url, defaults({
      maxRetries: 1,
      onSnapshot: rows => staged.push(...rows.getChild('value')),
      onSnapshotDiscard: () => { discarded++; staged = []; },
      onRefreshRequired: () => { refreshed++; },
    }));
    await assert.rejects(c.run(), { code: 'retry_exhausted' });
    assert.equal(c.cursor, undefined);
    assert.equal(c.schema, null);
    assert.deepEqual(staged, []);
    assert.deepEqual([discarded, refreshed, s.requests.length], [2, 0, 2]);
  });

  for (const maxRetries of [0, 1]) {
    test(`401 at retry budget ${maxRetries} still invalidates retained state`, { timeout: 5000 }, async t => {
      let refreshed = 0;
      const s = await server(t, (_req, res) => { res.writeHead(401); res.end(); });
      const c = subscribe(s.url, defaults({
        cursor: marker(1), maxRetries, onRefreshRequired: () => { refreshed++; },
      }));
      await assert.rejects(c.run(), { code: 'authentication_failed' });
      assert.equal(c.cursor, undefined);
      assert.equal(refreshed, 1);
      assert.equal(s.requests.length, maxRetries + 1);
    });
  }

  test('partial-frame limit terminates without buffering an unlimited data line', { timeout: 5000 }, async t => {
    const s = await server(t, (_req, res) => { headers(res); res.end('data: ' + 'x'.repeat(1024)); });
    const c = new BoilStreamSnapshotConsumer(s.url, defaults({ maxEventChars: 128 }));
    await assert.rejects(c.run(), { code: 'invalid_frame' });
    assert.equal(s.requests.length, 1);
  });

  test('close aborts an unresolved token provider without making an HTTP request', { timeout: 5000 }, async t => {
    const started = deferred();
    let signal;
    const s = await server(t, () => assert.fail('closed request reached server'));
    const c = new BoilStreamSnapshotConsumer(s.url, defaults({ getToken: context => { signal = context.signal; started.resolve(); return new Promise(() => {}); } }));
    const running = c.run();
    await started.promise;
    c.close();
    await running;
    assert.equal(signal.aborted, true);
    assert.equal(s.requests.length, 0);
  });

  test('token-provider deadline and retry budget are bounded even if callback never settles', { timeout: 5000 }, async t => {
    let calls = 0;
    const s = await server(t, () => assert.fail('missing credentials reached server'));
    const c = new BoilStreamSnapshotConsumer(s.url, defaults({
      ioTimeoutMs: 10, maxRetries: 1, getToken: () => { calls++; return new Promise(() => {}); },
    }));
    await assert.rejects(c.run(), { code: 'retry_exhausted' });
    assert.equal(calls, 2);
    assert.equal(s.requests.length, 0);
  });

  test('redirects never forward the bearer credential to another endpoint', { timeout: 5000 }, async t => {
    const destination = await server(t, () => assert.fail('redirect followed'));
    const s = await server(t, (_req, res) => { res.writeHead(307, { location: destination.url }); res.end(); });
    const c = new BoilStreamSnapshotConsumer(s.url, defaults({ maxRetries: 0 }));
    await assert.rejects(c.run(), { code: 'retry_exhausted' });
    assert.equal(s.requests.length, 1);
    assert.equal(destination.requests.length, 0);
  });
}
