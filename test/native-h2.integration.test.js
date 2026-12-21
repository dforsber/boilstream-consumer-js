import { binaryEvent, binaryHeaders } from './binary-wire.js';
import { test } from 'node:test';
import { channel } from 'node:diagnostics_channel';
import assert from 'node:assert/strict';
import { assertTransportDisposed } from './native-h2-assertions.js';
import { createSecureServer, sensitiveHeaders, constants } from 'node:http2';
import { readFileSync } from 'node:fs';
import { once } from 'node:events';
import { setImmediate as turn } from 'node:timers/promises';
import { createHttp2Fetch } from 'boilstream-consumer/native';

const liveHeaders = { ...binaryHeaders, 'x-boilstream-stream-version': '3' };
const identity = 'l1.' + '07'.repeat(16) + '.' + '1'.repeat(16) + '.' + '2'.repeat(16) + '.';
const ready = identity + '3.' + '0'.repeat(16);
const marker = n => identity + '0.' + String(n).padStart(16, '0');
const token = 'a'.repeat(64);
async function fixture(t, options = {}) {
  const cert = readFileSync(process.env.SSE_TEST_CERT);
  const { handle, ...tls } = options;
  const server = createSecureServer({ cert, key: readFileSync(process.env.SSE_TEST_KEY), ...tls });
  // A preconnect can be cancelled before TLS creates an H2 session.
  // Also retire accepted sockets that never reached the session event.
  const sockets = new Set(), sessions = new Set(), streams = [], requests = [];
  server.on('connection', socket => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
  });
  let connections = 0;
  server.on('session', session => {
    connections++; sessions.add(session);
    session.on('error', () => {});
    session.on('close', () => sessions.delete(session));
  });
  server.on('stream', (stream, headers) => {
    streams.push(stream); requests.push(headers); stream.on('error', () => {});
    if (handle) { handle(stream, headers, requests.length); return; }
    stream.respond({ ':status': 200, 'content-type': headers[':path'] === '/stream/v3' ? 'text/event-stream' : 'application/json' });
    if (headers[':path'] === '/stream/v3') stream.write('data: ready\n\n');
    else { stream.resume(); stream.on('end', () => stream.end('{}')); }
  });
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  t.after(async () => {
    const stopped = new Promise(resolve => server.close(resolve));
    for (const session of sessions) session.destroy();
    for (const socket of sockets) socket.destroy();
    await stopped;
  });
  return { server, origin: `https://127.0.0.1:${server.address().port}`, cert, sessions, streams, requests,
    get connections() { return connections; } };
}

if (process.env.SSE_TEST_UNTRUSTED) {
  test('native H2 requires verified TLS before sending any credential', { timeout: 5000 }, async t => {
    const f = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin] }); t.after(() => pool.close());
    await assert.rejects(pool.fetch(`${f.origin}/stream/v3`, { headers: { authorization: `Bearer ${token}` } }));
    assert.equal(f.requests.length, 0);
  });
} else {
  test('one native H2 session carries concurrent subscriptions and ingestion; cancel spares siblings', { timeout: 5000 }, async t => {
    const f = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxStreams: 6 }); t.after(() => pool.close());
    const options = { headers: { authorization: `Bearer ${token}`, accept: 'text/event-stream' } };
    const responses = await Promise.all(Array.from({ length: 5 }, () => pool.fetch(`${f.origin}/stream/v3`, options)));
    const readers = responses.map(response => response.body.getReader());
    for (const reader of readers) assert.match(new TextDecoder().decode((await reader.read()).value), /ready/);
    const written = await pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST', body: new Uint8Array([1, 2, 3]) });
    assert.equal(await written.text(), '{}');
    assert.equal(f.connections, 1);
    assert.equal(f.sessions.size, 1);
    const observed = pool.stats();
    assert.equal(observed.accepting, 1);
    assert.equal(observed.connecting + observed.draining, 0);
    assert.equal(observed.counters.sessionsCreated, 1);
    assert.equal(observed.counters.streamsCreated, 6);
    assert.ok(!JSON.stringify(observed).includes(token) && !JSON.stringify(observed).includes(f.origin));
    observed.counters.sessionsCreated = 999;
    assert.equal(pool.stats().counters.sessionsCreated, 1, 'diagnostic snapshots cannot mutate pool counters');
    for (const headers of f.requests) {
      assert.ok(headers[sensitiveHeaders].includes(':path'));
      if (headers.authorization) assert.ok(headers[sensitiveHeaders].includes('authorization'));
    }
    await readers[0].cancel();
    f.streams[1].write('data: sibling\n\n');
    assert.match(new TextDecoder().decode((await readers[1].read()).value), /sibling/);
    assert.equal(f.connections, 1);
    await Promise.all(readers.slice(1).map(reader => reader.cancel()));
    await pool.close();
    assertTransportDisposed(pool);
  });
}

const streamOptions = { headers: { accept: 'text/event-stream', authorization: `Bearer ${token}` } };
const waitFor = async predicate => {
  const deadline = Date.now() + 2000;
  while (!predicate()) { assert.ok(Date.now() < deadline, 'condition deadline'); await turn(); }
};
const settings = (session, value) => new Promise((resolve, reject) => session.settings(value, error => error ? reject(error) : resolve()));
const text = value => new TextDecoder().decode(value);
if (!process.env.SSE_TEST_UNTRUSTED) {
  test('quiet H2 stays live past both read deadlines, then delivers and cancels independently', { timeout: 5000 }, async t => {
    const { BoilStreamLiveConsumer } = await import('boilstream-consumer');
    const { tableFromArrays, tableToIPC } = await import('apache-arrow');
    const f = await fixture(t, { handle(stream, headers) {
      stream.respond({ ':status': 200, ...liveHeaders, 'x-boilstream-quiet': '1' });
      stream.write(binaryEvent('live-ready', null, ready));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, stallTimeoutMs: 120 });
    t.after(() => pool.close());
    const starts = [Promise.withResolvers(), Promise.withResolvers()];
    const received = Promise.withResolvers();
    const clients = starts.map((start, i) => new BoilStreamLiveConsumer(f.origin + '/stream/v3', {
      getToken: () => (i ? 'b' : 'a').repeat(64), fetch: pool.fetch, maxRetries: 0, ioTimeoutMs: 120,
      onLiveStart() { start.resolve(); },
      onBatch(table) { received.resolve([...table.getChild('value')]); },
      onRefreshRequired() { assert.fail('unexpected refresh'); },
    }));
    t.after(() => clients.forEach(client => client.close()));
    const runs = clients.map(c => c.run());
    const outcomes = Promise.allSettled(runs);
    await Promise.all(starts.map(s => s.promise));
    assert.deepEqual(f.requests.map(h => h['x-boilstream-quiet']), ['1', '1']);
    await new Promise(resolve => setTimeout(resolve, 320));
    assert.equal(pool.stats().active, 2);
    clients[0].close();
    await runs[0];
    const live = f.streams[f.requests.findIndex(h => h.authorization === 'Bearer ' + 'b'.repeat(64))];
    const batch = tableFromArrays({ value: BigInt64Array.of(12n) });
    live.write(binaryEvent('schema', tableToIPC(batch.slice(0, 0), 'stream')));
    live.write(binaryEvent('batch', tableToIPC(batch, 'stream'), marker(1)));
    assert.deepEqual(await received.promise, [12n]);
    assert.equal(f.connections, 1);
    assert.equal(f.requests.length, 2);
    clients[1].close();
    assert.deepEqual((await outcomes).map(r => r.status), ['fulfilled', 'fulfilled']);
    await pool.close();
    assertTransportDisposed(pool);
  });

  for (const mode of ['legacy', 'partial', 'no ready', 'disconnect']) {
    test('quiet H2 still terminates on ' + mode, { timeout: 4000 }, async t => {
      const { BoilStreamLiveConsumer } = await import('boilstream-consumer');
      const f = await fixture(t, { handle(stream) {
        stream.respond({ ':status': 200, ...liveHeaders, ...(mode !== 'legacy' && { 'x-boilstream-quiet': '1' }) });
        if (mode === 'no ready') return;
        stream.write(binaryEvent('live-ready', null, ready));
        if (mode === 'partial') stream.write(binaryEvent('heartbeat').subarray(0, 4));
      } });
      const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, stallTimeoutMs: 500 });
      t.after(() => pool.close());
      const client = new BoilStreamLiveConsumer(f.origin + '/stream/v3', {
        getToken: () => token, fetch: pool.fetch, maxRetries: 0, ioTimeoutMs: 130,
        onLiveStart() { if (mode === 'disconnect') f.streams[0].session.destroy(); },
        onBatch() { assert.fail('unexpected data'); }, onRefreshRequired() {},
      });
      t.after(() => client.close());
      await assert.rejects(client.run(), { code: 'retry_exhausted' });
      assert.equal(f.requests.length, 1);
      assert.equal(pool.stats().counters.stalledReaders, 0);
      await pool.close();
      assertTransportDisposed(pool);
    });
  }

  test('immediate live binary subscriptions reserve ingestion capacity on one verified H2 session', { timeout: 5000 }, async t => {
    const { BoilStreamLiveConsumer } = await import('boilstream-consumer');
    const { tableFromArrays, tableFromIPC, tableToIPC } = await import('apache-arrow');
    const identity = `l1.${'07'.repeat(16)}.${'1'.padStart(16, '0')}.${'13'.padStart(16, '0')}.`;
    const ready = `${identity}3.${'0'.repeat(16)}`, batch = `${identity}0.${'1'.padStart(16, '0')}`;
    const subscribers = new Map();
    const f = await fixture(t, { settings: { maxConcurrentStreams: 3 }, handle(stream, headers) {
      const principal = headers.authorization;
      if (headers[':path'] === '/stream/v3') {
        subscribers.set(principal, stream);
        stream.respond({ ':status': 200, ...binaryHeaders, 'x-boilstream-stream-version': '3' });
        stream.write(binaryEvent('live-ready', null, ready));
      } else {
        const chunks = [];
        stream.on('data', chunk => chunks.push(chunk));
        stream.on('end', () => {
          const bytes = Buffer.concat(chunks), table = tableFromIPC(bytes);
          const subscriber = subscribers.get(principal);
          subscriber.write(binaryEvent('schema', tableToIPC(table.slice(0, 0), 'stream')));
          subscriber.write(binaryEvent('batch', bytes, batch));
          stream.respond({ ':status': 200 }); stream.end('{}');
        });
      }
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxStreams: 3 });
    t.after(() => pool.close());
    const principals = ['a'.repeat(64), 'b'.repeat(64)];
    const starts = principals.map(() => Promise.withResolvers());
    const deliveries = principals.map(() => Promise.withResolvers());
    const clients = principals.map((principal, index) => new BoilStreamLiveConsumer(`${f.origin}/stream/v3`, {
      getToken: () => principal, fetch: pool.fetch, maxRetries: 0,
      onLiveStart(info) { assert.equal(info.historyIncluded, false); starts[index].resolve(); },
      onBatch(table, cursor) { assert.equal(cursor, batch); deliveries[index].resolve([...table.getChild('value')]); },
      onRefreshRequired() { assert.fail('unexpected refresh'); },
    }));
    t.after(() => clients.forEach(client => client.close()));
    const runs = clients.map(client => client.run());
    await Promise.all(starts.map(start => start.promise));
    const abort = new AbortController();
    const queued = assert.rejects(pool.fetch(`${f.origin}/stream/v3`, {
      headers: { authorization: `Bearer ${'c'.repeat(64)}`, accept: binaryHeaders['content-type'] }, signal: abort.signal,
    }), { name: 'AbortError' });
    assert.equal(pool.stats().pending, 1, 'third live subscription must leave the last stream for ingestion');
    for (const [index, principal] of principals.entries()) {
      const written = await pool.fetch(`${f.origin}/ingest`, { method: 'POST',
        headers: { authorization: `Bearer ${principal}` },
        body: tableToIPC(tableFromArrays({ value: BigInt64Array.of(BigInt(index + 41)) }), 'stream'),
      });
      assert.equal(await written.text(), '{}');
    }
    assert.deepEqual(await Promise.all(deliveries.map(delivery => delivery.promise)), [[41n], [42n]]);
    assert.equal(f.connections, 1);
    assert.equal(f.requests.filter(headers => headers[':path'] === '/stream/v3').length, 2);
    assert.equal(pool.stats().pending, 1);
    abort.abort(); await queued;
    clients.forEach(client => client.close()); await Promise.all(runs);
    await pool.close(); assertTransportDisposed(pool);
  });

  test('SETTINGS zero and one reserve finite capacity; cancelling a queued subscription sends no request', { timeout: 5000 }, async t => {
    const f = await fixture(t, { settings: { maxConcurrentStreams: 0 } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxPending: 1, requestTimeoutMs: 2000 }); t.after(() => pool.close());
    const connected = once(f.server, 'session');
    const pending = pool.fetch(`${f.origin}/stream/owner`);
    assert.equal(pool.stats().connecting, 1);
    const [session] = await connected;
    await settings(session, { maxConcurrentStreams: 0 });
    assert.equal(f.requests.length, 0); assert.equal(pool.stats().pending, 1);
    await settings(session, { maxConcurrentStreams: 1 });
    const held = await pending;
    const controller = new AbortController();
    const refused = assert.rejects(pool.fetch(`${f.origin}/stream/v3`, { ...streamOptions, signal: controller.signal }), { name: 'AbortError' });
    // The unread response still owns the peer's only stream. Only after
    // both body consumption and transport close can the reserve be used.
    await assert.rejects(pool.fetch(f.origin + '/stream/owner'), { code: 'queue_full' });
    assert.equal(await held.text(), '{}');
    await waitFor(() => pool.stats().active === 0);
    assert.equal(pool.stats().pending, 1);
    assert.equal(await (await pool.fetch(`${f.origin}/stream/owner`)).text(), '{}');
    controller.abort(); await refused;
    assert.equal(f.requests.length, 2);
    assert.equal(f.connections, 1);
  });

  test('a full pending budget on one owner leaves ten admitted writes and live reads on another independent', { timeout: 5000 }, async t => {
    const blocked = await fixture(t, { settings: { maxConcurrentStreams: 0 } });
    const arrivals = new Map();
    let live;
    const owner = await fixture(t, { settings: { maxConcurrentStreams: 11 }, handle(stream, headers) {
      if (headers[':path'] === '/stream/v3') {
        live = stream;
        stream.respond({ ':status': 200 });
        stream.write('ready');
        return;
      }
      assert.equal(headers[':path'], '/h2/ingest');
      const chunks = [];
      stream.on('data', chunk => chunks.push(chunk));
      stream.on('end', () => {
        const id = Buffer.concat(chunks).toString();
        assert.ok(!arrivals.has(id));
        arrivals.set(id, stream);
        if (arrivals.size < 10) return;
        for (const [key, request] of arrivals) if (key !== '0') request.end(key);
        live.write('progress');
      });
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [blocked.origin, owner.origin], ca: owner.cert,
      maxStreams: 11, maxPending: 1, maxPendingBytes: 1 });
    t.after(() => pool.close());
    const writer = pool.connection(owner.origin);
    const reader = (await writer.fetch(owner.origin + '/stream/v3', streamOptions)).body.getReader();
    assert.equal(text((await reader.read()).value), 'ready');
    const connected = once(blocked.server, 'session');
    const abort = new AbortController();
    const waiting = assert.rejects(pool.fetch(blocked.origin + '/h2/ingest',
      { method: 'POST', body: 'x', signal: abort.signal }), { name: 'AbortError' });
    try {
      const [session] = await connected;
      await settings(session, { maxConcurrentStreams: 0 });
      assert.equal(pool.stats().pending, 1);
      await assert.rejects(pool.fetch(blocked.origin + '/stream/v3'), { code: 'queue_full' });
      await assert.rejects(writer.fetch(owner.origin + '/h2/ingest', { method: 'POST', body: 'xx' }), { code: 'queue_full' });
      const sends = Array.from({ length: 10 }, (_, i) =>
        writer.fetch(owner.origin + '/h2/ingest', { method: 'POST', body: String(i) }).then(r => r.text()));
      const first = sends[0].then(value => ({ value }), error => ({ error }));
      assert.deepEqual(await Promise.all(sends.slice(1)), Array.from('123456789'));
      assert.equal(text((await reader.read()).value), 'progress');
      assert.equal(pool.stats().pending, 1);
      arrivals.get('0').end('0');
      assert.deepEqual(await first, { value: '0' });
      assert.equal(owner.requests.length, 11);
      assert.equal(blocked.requests.length, 0);
      assert.equal(owner.connections, 1);
      assert.equal(blocked.connections, 1);
    } finally {
      abort.abort(); await waiting;
      await reader.cancel();
      await pool.close();
    }
    assertTransportDisposed(pool);
  });

  test('an earlier live request survives a refill burst while the finite reserve advances', { timeout: 5000 }, async t => {
    const f = await fixture(t, { settings: { maxConcurrentStreams: 0 } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert });
    t.after(() => pool.close());
    const connected = once(f.server, 'session');
    const live = pool.fetch(f.origin + '/stream/v3', streamOptions);
    const [session] = await connected;
    await settings(session, { maxConcurrentStreams: 0 });
    const pages = Array.from({ length: 8 }, () => pool.fetch(f.origin + '/stream/snapshot').then(r => r.text()));
    assert.equal(pool.stats().pending, 9);
    await settings(session, { maxConcurrentStreams: 2 });
    const reader = (await live).body.getReader();
    assert.match(text((await reader.read()).value), /ready/);
    assert.deepEqual(await Promise.all(pages), Array(8).fill('{}'));
    await reader.cancel();
    assert.equal(f.requests[0][':path'], '/stream/v3');
    assert.equal(f.connections, 1);
    await pool.close(); assertTransportDisposed(pool);
  });

  test('SETTINGS reduction waits for existing streams to retire without opening extra sessions', { timeout: 5000 }, async t => {
    const f = await fixture(t, { settings: { maxConcurrentStreams: 3 } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    const readers = (await Promise.all([0, 1].map(() => pool.fetch(`${f.origin}/stream/v3`, streamOptions))))
      .map(response => response.body.getReader());
    for (const reader of readers) await reader.read();
    await settings([...f.sessions][0], { maxConcurrentStreams: 1 });
    const pending = pool.fetch(`${f.origin}/stream/owner`);
    assert.equal(pool.stats().pending, 1);
    await readers[0].cancel(); await waitFor(() => pool.stats().active === 1);
    assert.equal(pool.stats().pending, 1);
    await readers[1].cancel();
    assert.equal(await (await pending).text(), '{}');
    assert.equal(f.connections, 1);
  });

  test('connection-scoped queued writes never migrate on GOAWAY and active streams drain', { timeout: 5000 }, async t => {
    const f = await fixture(t, { settings: { maxConcurrentStreams: 2 } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert });
    t.after(() => pool.close());
    const bound = pool.connection(f.origin);
    assert.equal(bound, pool.connection(f.origin));
    const feed = await bound.fetch(f.origin + '/stream/v3', streamOptions);
    const reader = feed.body.getReader();
    await reader.read();
    const held = await bound.fetch(f.origin + '/hold');
    const body = new ReadableStream({ pull() { assert.fail('upload started'); } }, { highWaterMark: 0 });
    const queued = assert.rejects(bound.fetch(f.origin + '/write', { method: 'POST', body }), { code: 'connection_retired' });
    assert.equal(pool.stats().pending, 1);
    const session = [...f.sessions][0];
    session.goaway(constants.NGHTTP2_NO_ERROR, f.streams[1].id);
    await queued;
    assert.equal(f.connections, 1);
    assert.equal(pool.stats().pending, 0);
    f.streams[0].write('data: draining\n\n');
    assert.match(text((await reader.read()).value), /draining/);
    const next = pool.connection(f.origin);
    assert.notEqual(bound, next);
    await assert.rejects(bound.fetch(f.origin + '/write', { method: 'POST', body: 'old' }), { code: 'connection_retired' });
    assert.equal(await (await next.fetch(f.origin + '/setup')).text(), '{}');
    assert.equal(await held.text(), '{}');
    await reader.cancel();
    assert.equal(f.connections, 2);
    assert.deepEqual(f.requests.map(h => h[':path']), ['/stream/v3', '/hold', '/setup']);
  });

  test('connection identity cannot cross origins or survive idle eviction', { timeout: 5000 }, async t => {
    const f = await fixture(t), other = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin, other.origin], ca: f.cert, idleTimeoutMs: 100 });
    t.after(() => pool.close());
    const first = pool.connection(f.origin);
    await assert.rejects(first.fetch(other.origin + '/write'), { code: 'connection_retired' });
    assert.equal(other.connections, 0);
    const replies = await Promise.all(Array.from({ length: 10 }, async () =>
      (await first.fetch(f.origin + '/write', { method: 'POST', body: 'row' })).text()));
    assert.deepEqual(replies, Array(10).fill('{}'));
    assert.equal(f.connections, 1);
    await waitFor(() => !pool.stats().sessions);
    await assert.rejects(first.fetch(f.origin + '/write'), { code: 'connection_retired' });
    assert.notEqual(first, pool.connection(f.origin));
    await pool.close();
    assert.throws(() => pool.connection(f.origin), { code: 'pool_closed' });
    assertTransportDisposed(pool);
  });

  test('V3 uses only the bound connection and exact stream selectors across concurrent readers', { timeout: 5000 }, async t => {
    const { BoilStreamLiveConsumer } = await import('boilstream-consumer');
    const f = await fixture(t, { handle(stream) {
      stream.respond({ ':status': 200, ...liveHeaders });
      stream.write(binaryEvent('live-ready', null, ready));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert });
    t.after(() => pool.close());
    const connection = pool.connection(f.origin);
    const options = { ownerRouting: { allowedOrigins: [f.origin] }, maxRetries: 0,
      onLiveStart() {}, onBatch() {}, onRefreshRequired() {} };
    const url = 'https://seed.invalid/stream/v3';
    const scopes = [1, 2, 3].map(topic => ({ session: '6829cb36-4159-5534-a083-05fad36466a' + topic, topic, connection }));
    const starts = scopes.map(() => Promise.withResolvers());
    const clients = scopes.map((scope, i) => new BoilStreamLiveConsumer(url, {
      ...options, getBinding: async () => scope, onLiveStart({ownerOrigin}) { starts[i].resolve(ownerOrigin); },
    }));
    const running = clients.map(c => c.run());
    assert.deepEqual(await Promise.all(starts.map(s => s.promise)), scopes.map(() => f.origin));
    clients.forEach(c => c.close());
    await Promise.all(running);
    assert.equal(f.connections, 1);
    assert.deepEqual(f.requests.map(h => [h[':path'], h.authorization, h['x-boilstream-session'], h['x-boilstream-topic']]).sort(),
      scopes.map(s => ['/stream/v3', undefined, s.session, String(s.topic)]));
    for (const bad of [{session:'wrong'}, {topic:0}, {topic:2**32}, {connection:{...connection, origin:'https://other.invalid'}}]) {
      const client = new BoilStreamLiveConsumer(url, { ...options, getBinding: () => ({ ...scopes[0], ...bad }) });
      await assert.rejects(client.run(), { code:'invalid_credential' });
    }
    assert.throws(() => new BoilStreamLiveConsumer(url, { ...options, getBinding: () => scopes[0], getToken: () => token }));
    assert.equal(f.requests.length, scopes.length);
  });

  test('a misdirected bound V3 read rebinds on the new owner without bearer discovery', { timeout: 5000 }, async t => {
    const { BoilStreamLiveConsumer } = await import('boilstream-consumer');
    const old = await fixture(t, { handle(stream) {
      stream.respond({ ':status': 421 }); stream.end();
    } });
    const owner = await fixture(t, { handle(stream) {
      stream.respond({ ':status': 200, ...liveHeaders });
      stream.write(binaryEvent('live-ready', null, ready));
    } });
    const allowedOrigins = [old.origin, owner.origin];
    const pool = createHttp2Fetch({ allowedOrigins, ca: owner.cert });
    t.after(() => pool.close());
    let calls = 0, admitted;
    const client = new BoilStreamLiveConsumer(old.origin + '/stream/v3', {
      ownerRouting: { allowedOrigins }, retryMinMs: 1, retryMaxMs: 1, maxRetries: 1,
      getBinding: () => ({ session:'6829cb36-4159-5534-a083-05fad36466a1', topic:1,
        connection: pool.connection(allowedOrigins[calls++]) }),
      onLiveStart({ownerOrigin}) { admitted = ownerOrigin; client.close(); },
      onBatch() {}, onRefreshRequired() {},
    });
    await client.run();
    assert.equal(admitted, owner.origin);
    for (const server of [old, owner]) {
      assert.deepEqual(server.requests.map(h => [h[':path'], h.authorization]), [['/stream/v3', undefined]]);
    }
  });

  test('setup nonce matches only the direct TLS 1.3 peer and requires no HTTP probe', { timeout: 5000 }, async t => {
    const f = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert });
    t.after(() => pool.close());
    const accepted = once(f.server, 'session');
    const original = pool.connection(f.origin);
    const values = await Promise.all(Array.from({ length: 10 }, () => original.setupNonce()));
    const [session] = await accepted;
    const expected = session.socket.exportKeyingMaterial(32, 'EXPORTER-BoilStream-H2-Setup-v1', Buffer.alloc(0)).toString('base64url');
    assert.equal(new Set(values).size, 1);
    assert.ok(values.every(value => value === expected));
    assert.equal(f.requests.length, 0);
    const feed = await original.fetch(f.origin + '/stream/v3', streamOptions);
    session.goaway(constants.NGHTTP2_NO_ERROR, f.streams[0].id);
    await waitFor(() => pool.stats().draining === 1);
    await assert.rejects(original.setupNonce(), { code: 'connection_retired' });
    assert.notEqual(await pool.connection(f.origin).setupNonce(), expected);
    await feed.body.cancel();
  });

  test('TLS 1.2 cannot supply a connection setup nonce', { timeout: 5000 }, async t => {
    const f = await fixture(t, { maxVersion: 'TLSv1.2' });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert });
    t.after(() => pool.close());
    await assert.rejects(pool.connection(f.origin).setupNonce(), { code: 'tls13_required' });
    assert.equal(f.requests.length, 0);
  });

  test('GOAWAY drains admitted siblings while one replacement accepts new requests', { timeout: 5000 }, async t => {
    const f = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    const responses = await Promise.all([0, 1].map(() => pool.fetch(`${f.origin}/stream/v3`, streamOptions)));
    const readers = responses.map(response => response.body.getReader());
    for (const reader of readers) await reader.read();
    const first = [...f.sessions][0];
    first.goaway(constants.NGHTTP2_NO_ERROR, f.streams[1].id);
    f.streams[0].write('data: after-goaway\n\n');
    assert.match(text((await readers[0].read()).value), /after-goaway/);
    assert.equal(await (await pool.fetch(`${f.origin}/stream/owner`)).text(), '{}');
    assert.equal(f.connections, 2); assert.equal(pool.stats().sessions, 2);
    assert.equal(pool.stats().accepting, 1);
    assert.equal(pool.stats().draining, 1);
    assert.equal(pool.stats().counters.goaways, 1);
    f.streams[1].write('data: healthy\n\n');
    assert.match(text((await readers[1].read()).value), /healthy/);
    await Promise.all(readers.map(reader => reader.cancel()));
    await waitFor(() => pool.stats().sessions === 1);
    assert.equal(pool.stats().draining, 0);
    assert.equal(pool.stats().counters.sessionsClosed, 1);
    assert.equal(await (await pool.fetch(`${f.origin}/stream/owner`)).text(), '{}');
    assert.equal(f.connections, 2);
  });

  test('completed but unread bodies retain admission and time out without killing a healthy sibling', { timeout: 5000 }, async t => {
    const f = await fixture(t, { handle(stream, _headers, n) {
      stream.respond({ ':status': 200 });
      if (n === 1) { stream.end('x'.repeat(32768)); return; }
      const timer = setInterval(() => stream.write('heartbeat\n'), 20);
      stream.on('close', () => clearInterval(timer));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxStreams: 3, stallTimeoutMs: 200 });
    t.after(() => pool.close());
    const stale = await pool.fetch(`${f.origin}/stream/v3`, streamOptions);
    const healthy = (await pool.fetch(`${f.origin}/stream/v3`, streamOptions)).body.getReader();
    assert.equal(pool.stats().active, 2);
    while (pool.stats().active === 2) assert.match(text((await healthy.read()).value), /heartbeat/);
    await assert.rejects(stale.text(), { code: 'reader_stalled' });
    assert.equal(pool.stats().counters.stalledReaders, 1);
    assert.equal(pool.stats().counters.resets, 1);
    assert.match(text((await healthy.read()).value), /heartbeat/);
    assert.equal(f.connections, 1);
    await healthy.cancel();
  });

  test('reset and 421 never replay a POST or add a hidden request retry', { timeout: 5000 }, async t => {
    const f = await fixture(t, { handle(stream, _headers, n) {
      if (n === 1) stream.close(constants.NGHTTP2_REFUSED_STREAM);
      else { stream.respond({ ':status': 421 }); stream.end('{}'); }
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    await assert.rejects(pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST', body: 'payload' }));
    assert.equal(f.requests.length, 1);
    const response = await pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST', body: 'payload' });
    assert.equal(response.status, 421); await response.text();
    assert.equal(f.requests.length, 2);
  });

  test('complete early refusal survives NO_ERROR reset during a flow-controlled upload', { timeout: 5000 }, async t => {
    const refusal = { error: 'setup busy '.repeat(1024), code: 'ingestion_capacity', resource: 'setup', accepted: false, retry_after_ms: 100 };
    const f = await fixture(t, { settings: { initialWindowSize: 0 }, handle(stream, headers) {
      if (headers[':method'] === 'GET') { stream.respond({ ':status': 200 }); stream.end('{}'); return; }
      stream.respond({ ':status': 503, 'content-type': 'application/json', 'retry-after': '1', 'x-retry-after-ms': '100' });
      const encoded = JSON.stringify(refusal), split = Math.floor(encoded.length / 2);
      stream.write(encoded.slice(0, split), () => setImmediate(() =>
        stream.end(encoded.slice(split), () => stream.close(constants.NGHTTP2_NO_ERROR))));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    let cancelled = 0;
    const bytes = new Uint8Array(128 * 1024);
    const producer = new ReadableStream({ pull(controller) { controller.enqueue(bytes); }, cancel() { cancelled++; } });
    for (const [index, body] of [bytes, producer].entries()) {
      const response = await pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST', body });
      assert.equal(response.status, 503);
      if (body === producer) {
        // Wait for the client to observe the reset and release the upload
        // before consuming any response bytes. This is a real late reader.
        await waitFor(() => cancelled === 1 && !producer.locked);
        assert.equal(pool.stats().active, 1, 'unread response still owns its admission');
      }
      assert.deepEqual(await response.json(), refusal);
      assert.equal(f.requests.length, index + 1, 'an early refusal does not authorize transport replay');
      await waitFor(() => pool.stats().active === 0);
    }
    assert.equal(cancelled, 1, 'stopped upload must release its source');
    assert.equal(producer.locked, false);
    assert.equal(await (await pool.fetch(`${f.origin}/healthy`)).text(), '{}');
    assert.equal(f.connections, 1, 'stopping one upload preserves the connection');
    await pool.close();
    assertTransportDisposed(pool);
  });

  test('early response truncation and error resets never become complete refusals', { timeout: 5000 }, async t => {
    const f = await fixture(t, { settings: { initialWindowSize: 0 }, handle(stream, headers) {
      const path = headers[':path'];
      if (path === '/no-headers') { stream.close(constants.NGHTTP2_NO_ERROR); return; }
      stream.respond({ ':status': 503, 'content-type': 'application/json',
        ...(path === '/short-body' ? { 'content-length': '1000' } : {}) });
      if (path === '/error-reset') stream.write('{}', () => stream.destroy(new Error('fixture interrupted response')));
      else stream.end(path === '/invalid-json' ? '{"accepted":false' : '{}',
        () => stream.close(constants.NGHTTP2_NO_ERROR));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    for (const path of ['/no-headers', '/short-body', '/invalid-json', '/error-reset']) {
      await assert.rejects(async () => {
        const response = await pool.fetch(`${f.origin}${path}`, { method: 'POST', body: new Uint8Array(128 * 1024) });
        await response.json();
      }, undefined, path);
    }
    assert.equal(f.requests.length, 4, 'incomplete replies must never replay requests');
    await pool.close();
    assertTransportDisposed(pool);
  });

  test('unread early refusal expires without retaining its upload or blocking a healthy sibling', { timeout: 5000 }, async t => {
    const f = await fixture(t, { settings: { initialWindowSize: 0 }, handle(stream, headers) {
      stream.respond({ ':status': headers[':method'] === 'POST' ? 503 : 200 });
      stream.end('{}', () => stream.close(constants.NGHTTP2_NO_ERROR));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxStreams: 2, stallTimeoutMs: 200 });
    t.after(() => pool.close());
    let cancelled = 0;
    const body = new ReadableStream({ pull(controller) { controller.enqueue(new Uint8Array(128 * 1024)); }, cancel() { cancelled++; } });
    const stalled = await pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST', body });
    await waitFor(() => cancelled === 1 && !body.locked);
    assert.equal(pool.stats().active, 1);
    assert.deepEqual(await (await pool.fetch(`${f.origin}/healthy`)).json(), {});
    await waitFor(() => pool.stats().active === 0);
    await assert.rejects(stalled.json(), { code: 'reader_stalled' });
    assert.equal(cancelled, 1);
    assert.equal(f.requests.length, 2);
    assert.equal(f.connections, 1);
    await pool.close();
    assertTransportDisposed(pool);
  });

  test('intake workload retries actual early refusals but never an accepted write with a lost ACK', { timeout: 5000 }, async t => {
    const { runIntakeWorker } = await import('./intake-workload.mjs');
    const { tableFromIPC } = await import('apache-arrow');
    let posts = 0, persisted = 0, lose = false;
    const f = await fixture(t, { settings: { initialWindowSize: 0 }, handle(stream, headers) {
      if (headers[':method'] === 'GET') {
        stream.respond({ ':status': 200 });
        stream.end(JSON.stringify({ protocol: 'boilstream-http-ingest-route-v1', endpoint: f.origin })); return;
      }
      posts++;
      if (posts <= 2) {
        stream.respond({ ':status': posts === 1 ? 429 : 503, 'content-type': 'application/json', 'retry-after': '1', 'x-retry-after-ms': '100' });
        stream.end(JSON.stringify({ error: 'busy', code: 'ingestion_capacity', resource: posts === 1 ? 'queue' : 'setup', accepted: false, retry_after_ms: 100 }),
          () => stream.close(constants.NGHTTP2_NO_ERROR)); return;
      }
      stream.session.settings({ initialWindowSize: 262144 });
      const chunks = []; stream.on('data', chunk => chunks.push(chunk));
      stream.on('end', () => {
        const table = tableFromIPC(Buffer.concat(chunks));
        assert.equal(table.numRows, 4096);
        assert.deepEqual([table.get(0).worker, table.get(4095).sequence, table.get(4095).value], [2n, 4095n, 2004095n]);
        persisted += table.numRows;
        if (lose) stream.destroy(new Error('fixture lost acknowledgement'));
        else { stream.respond({ ':status': 200 }); stream.end(JSON.stringify({ status: 'success', rows: table.numRows })); }
      });
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    const options = { fetch: pool.fetch, origin: f.origin, allowedOrigins: [f.origin], token, worker: 2, size: 4096, deadline: performance.now() + 4000 };
    const accepted = await runIntakeWorker({ ...options, batches: 1 });
    assert.deepEqual(accepted.map(row => row.outcome), ['refused', 'refused', 'accepted']);
    assert.equal(posts, 3); assert.equal(persisted, 4096);
    lose = true;
    const uncertain = await runIntakeWorker({ ...options, batches: 2 });
    assert.deepEqual(uncertain.map(row => row.outcome), ['uncertain']);
    assert.equal(posts, 4); assert.equal(persisted, 8192, 'lost ACK must not replay already accepted rows');
    assert.equal(f.connections, 1);
    await pool.close(); assertTransportDisposed(pool);
  });

  test('owned intake process shares H2 and emits exact worker outcomes without credentials', { timeout: 5000 }, async t => {
    const { spawn } = await import('node:child_process');
    const { fileURLToPath } = await import('node:url');
    const { tableFromIPC } = await import('apache-arrow');
    const rows = [];
    const f = await fixture(t, { handle(stream, headers) {
      if (headers[':method'] === 'GET') {
        stream.respond({ ':status': 200 });
        stream.end(JSON.stringify({ protocol: 'boilstream-http-ingest-route-v1', endpoint: f.origin })); return;
      }
      const chunks = []; stream.on('data', chunk => chunks.push(chunk));
      stream.on('end', () => {
        const table = tableFromIPC(Buffer.concat(chunks));
        rows.push(...table.toArray().map(row => [Number(row.worker), Number(row.sequence), Number(row.value)]));
        stream.respond({ ':status': 200 }); stream.end(JSON.stringify({ status: 'success', rows: table.numRows }));
      });
    } });
    const child = spawn(process.execPath, [fileURLToPath(new URL('./server.intake.mjs', import.meta.url))], { env: { PATH: process.env.PATH } });
    t.after(() => { if (child.exitCode === null && child.signalCode === null) child.kill(); });
    let output = '', errors = '';
    child.stdout.on('data', chunk => { output += chunk; assert.ok(output.length < 1024 * 1024); });
    child.stderr.on('data', chunk => { errors += chunk; assert.ok(errors.length < 1024 * 1024); });
    child.stdin.end(JSON.stringify({ ca: process.env.SSE_TEST_CERT, allowedOrigins: [f.origin],
      tenants: ['private-A', 'private-B'].map(token => ({ origin: f.origin, token })),
      workersPerTenant: 3, batches: 2, size: 5, concurrency: 2, maximumSeconds: 3 }));
    const [code] = await once(child, 'close'); assert.equal(code, 0, errors);
    assert.ok(!output.includes('private-'));
    const result = JSON.parse(output); assert.equal(result.transport, 'boilstream-consumer/native');
    assert.deepEqual(Object.keys(result.workers), ['0', '1', '2', '3', '4', '5']);
    for (const outcomes of Object.values(result.workers)) {
      assert.deepEqual(outcomes.map(row => [row.outcome, row.accepted_rows]), [['accepted', 5], ['accepted', 5]]);
    }
    rows.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
    assert.deepEqual(rows, Array.from({ length: 60 }, (_, i) => [Math.floor(i / 10), i % 10, Math.floor(i / 10) * 1000000 + i % 10]));
    assert.equal(f.connections, 1);
    assertTransportDisposed({ stats: () => result.resources });
  });

  test('origin eviction is limited to idle sessions and never evicts an admitted stream', { timeout: 5000 }, async t => {
    const a = await fixture(t), b = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [a.origin, b.origin], ca: a.cert, maxOrigins: 1 }); t.after(() => pool.close());
    const reader = (await pool.fetch(`${a.origin}/stream/v3`, streamOptions)).body.getReader();
    await reader.read();
    await assert.rejects(pool.fetch(`${b.origin}/stream/owner`), { code: 'origin_limit' });
    assert.equal(pool.stats().counters.refusals, 1);
    assert.equal(b.connections, 0);
    await reader.cancel(); await waitFor(() => pool.stats().active === 0);
    assert.equal(await (await pool.fetch(`${b.origin}/stream/owner`)).text(), '{}');
    assert.equal(pool.stats().origins, 1);
    assert.equal(b.connections, 1);
  });

  test('bounded pending count/bytes, queued deadline and pool shutdown release all waiters', { timeout: 5000 }, async t => {
    const f = await fixture(t, { settings: { maxConcurrentStreams: 0 } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxPending: 1, maxPendingBytes: 16, requestTimeoutMs: 100 });
    t.after(() => pool.close());
    await assert.rejects(pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST', body: 'x'.repeat(17) }), { code: 'queue_full' });
    assert.equal(f.connections, 0);
    const first = assert.rejects(pool.fetch(`${f.origin}/stream/owner`), { code: 'request_timeout' });
    await assert.rejects(pool.fetch(`${f.origin}/stream/owner`), { code: 'queue_full' });
    await first; assert.equal(f.requests.length, 0);
    const second = assert.rejects(pool.fetch(`${f.origin}/stream/owner`), { code: 'pool_closed' });
    await pool.close(); await second;
    assertTransportDisposed(pool);
    assert.equal(pool.stats().counters.refusals, 2);
    assert.equal(pool.stats().counters.streamsCreated, 0);
    await assert.rejects(pool.fetch(`${f.origin}/stream/owner`), { code: 'pool_closed' });
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('repeated GOAWAY bounds draining overlap and waits before opening a third connection', { timeout: 5000 }, async t => {
    const f = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    const old = (await pool.fetch(`${f.origin}/stream/v3`, streamOptions)).body.getReader(); await old.read();
    const one = [...f.sessions][0]; one.goaway(constants.NGHTTP2_NO_ERROR, f.streams[0].id);
    f.streams[0].write('data: draining\n\n'); await old.read();
    const current = (await pool.fetch(`${f.origin}/stream/v3`, streamOptions)).body.getReader(); await current.read();
    const two = [...f.sessions].find(session => session !== one);
    two.goaway(constants.NGHTTP2_NO_ERROR, f.streams[1].id);
    f.streams[1].write('data: draining\n\n'); await current.read();
    const pending = pool.fetch(`${f.origin}/stream/owner`);
    assert.equal(pool.stats().pending, 1); assert.equal(pool.stats().sessions, 2);
    await old.cancel();
    assert.equal(await (await pending).text(), '{}');
    assert.equal(f.connections, 3); assert.ok(pool.stats().sessions <= 2);
    f.streams[1].write('data: still-here\n\n');
    assert.match(text((await current.read()).value), /still-here/);
    await current.cancel();
  });

  test('aborting a streaming POST cancels its source and response while an SSE sibling continues', { timeout: 5000 }, async t => {
    let sourceCancelled = 0;
    const f = await fixture(t, { handle(stream, headers) {
      stream.respond({ ':status': 200 });
      if (headers[':method'] === 'POST') stream.resume();
      else stream.write('data: ready\n\n');
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    const sibling = (await pool.fetch(`${f.origin}/stream/v3`, streamOptions)).body.getReader(); await sibling.read();
    const controller = new AbortController();
    const body = new ReadableStream({ start(c) { c.enqueue(new Uint8Array(32768)); }, cancel() { sourceCancelled++; } });
    const response = await pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST', body, signal: controller.signal, duplex: 'half' });
    controller.abort();
    await assert.rejects(response.text(), { name: 'AbortError' });
    await waitFor(() => sourceCancelled === 1 && pool.stats().active === 1);
    f.streams[0].write('data: intact\n\n'); assert.match(text((await sibling.read()).value), /intact/);
    assert.equal(f.connections, 1); await sibling.cancel();
  });

  test('a failed connection is discarded and the next explicit request may connect again', { timeout: 5000 }, async t => {
    const f = await fixture(t);
    const port = f.server.address().port;
    await new Promise(resolve => f.server.close(resolve));
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    await assert.rejects(pool.fetch(`${f.origin}/stream/owner`), { code: 'connection_failed' });
    await waitFor(() => pool.stats().sessions === 0);
    assert.equal(pool.stats().counters.connectionErrors, 1);
    assert.equal(pool.stats().counters.sessionsCreated, 1);
    assert.equal(pool.stats().counters.sessionsClosed, 1);
    f.server.listen(port, '127.0.0.1'); await once(f.server, 'listening');
    assert.equal(await (await pool.fetch(`${f.origin}/stream/owner`)).text(), '{}');
    assert.equal(f.connections, 1);
  });

  test('native redirects never forward credentials and errors never reveal the token-bearing URL', { timeout: 5000 }, async t => {
    const other = await fixture(t);
    const seed = await fixture(t, { handle(stream) {
      stream.respond({ ':status': 307, location: `${other.origin}/ingest/${token}` }); stream.end();
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [seed.origin, other.origin], ca: seed.cert }); t.after(() => pool.close());
    await assert.rejects(pool.fetch(`${seed.origin}/ingest/${token}`, { method: 'POST', body: 'payload' }), error => {
      assert.equal(error.code, 'unsupported_response');
      assert.ok(!error.message.includes(token) && !error.message.includes(seed.origin)); return true;
    });
    assert.equal(seed.requests.length, 1); assert.equal(other.connections, 0);
  });

  test('unsupported fetch behavior is rejected before connecting and TLS policy cannot be weakened', { timeout: 5000 }, async t => {
    const f = await fixture(t);
    assert.throws(() => createHttp2Fetch({ allowedOrigins: [f.origin], rejectUnauthorized: false }), { code: 'invalid_options' });
    assert.throws(() => createHttp2Fetch({ allowedOrigins: [f.origin], toString: 1 }), { code: 'invalid_options' });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert }); t.after(() => pool.close());
    for (const init of [{ credentials: 'include' }, { redirect: 'follow' }, { headers: { cookie: token } },
      { method: 'HEAD' }, { headers: { host: 'other.example' } }, { headers: { 'accept-encoding': 'gzip' } },
      { method: 'POST', body: {} }, { method: 7 }, null]) {
      await assert.rejects(pool.fetch(`${f.origin}/stream/owner`, init));
    }
    await assert.rejects(pool.fetch('https://untrusted.example/stream/v3'));
    assert.equal(f.connections, 0);
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  for (const format of ['binary', 'sse']) test(`${format}: the subscription manager, actual live SDK and two ingesters share one H2 connection with exact rows`, { timeout: 5000 }, async t => {
    const { BoilStreamLiveConsumer, BoilStreamSubscriptions } = await import('boilstream-consumer');
    const { tableFromArrays, tableToIPC, tableFromIPC } = await import('apache-arrow');
    const tokens = [token, 'b'.repeat(64)], live = new Map(), applied = [[], []], admitted = [];
    let starts = 0, refreshes = 0, runError;
    const encode = rows => Buffer.from(tableToIPC(tableFromArrays({ value: new Float64Array(rows) }), 'stream')).toString('base64');
    const schema = Buffer.from(tableToIPC(tableFromArrays({ value: new Float64Array([0]) }).slice(0, 0), 'stream')).toString('base64');
    const frame = format === 'binary' ? binaryEvent : (kind, data, cursor) => `event: ${kind}\n${cursor ? `id: ${cursor}\n` : ''}data: ${data}\n\n`;
    const f = await fixture(t, { handle(stream, headers) {
      if (headers[':path'] === '/stream/owner') {
        stream.respond({ ':status': 200, 'content-type': 'application/json' });
        stream.end(JSON.stringify({ protocol: 'boilstream-http-stream-route-v1', endpoint: f.origin }));
      } else if (headers[':path'] === '/stream/v3') {
        const identity = headers.authorization.slice('Bearer '.length), index = tokens.indexOf(identity);
        assert.equal(headers.accept, format === 'binary' ? binaryHeaders['content-type'] : 'text/event-stream');
        stream.respond({ ':status': 200, ...(format === 'binary' ? liveHeaders : { 'content-type': 'text/event-stream', 'x-boilstream-sse-version': '3' }) });
        live.set(identity, stream);
        for (const part of [frame('live-ready', '{}', ready), frame('schema', schema), frame('batch', encode([index]), marker(1))]) stream.write(part);
      } else {
        const identity = headers[':path'].slice('/ingest/'.length), chunks = [];
        stream.on('data', chunk => chunks.push(chunk));
        stream.on('end', () => {
          const bytes = Buffer.concat(chunks), rows = tableFromIPC(bytes).getChild('value').toArray();
          admitted.push(...rows);
          live.get(identity).write(frame('batch', bytes.toString('base64'), marker(2)));
          stream.respond({ ':status': 200, 'content-type': 'application/json' });
          stream.end(JSON.stringify({ rows: rows.length }));
        });
      }
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxStreams: 3 }); t.after(() => pool.close());
    const consumers = [], topics = ['0','1'];
    const manager = new BoilStreamSubscriptions({
      maxSubscriptions:2,
      subscription(topic) {
        const index=Number(topic);
        return {url:`${f.origin}/stream/v3`,options:{
          format, fetch:pool.fetch, ownerRouting:{allowedOrigins:[]}, getToken:()=>tokens[index],
          mode:"live", onLiveStart() { starts++; }, onRefreshRequired() {refreshes++;},
          onBatch:table=>{
            applied[index].push(...table.getChild('value'));
            manager.set({principal:'fixture',generation:1,topics:topics.filter(topic=>applied[Number(topic)].length<2)});
          }, retryMinMs:1,retryMaxMs:1,maxRetries:0,
        }};
      },
      createConsumer(url,options) {const consumer=new BoilStreamLiveConsumer(url,options);consumers.push(consumer);return consumer;},
      onError(_topic,error) {runError=error;},
    });
    t.after(()=>manager.close());
    manager.set({principal:'fixture',generation:1,topics});
    await waitFor(() => { if (runError) throw runError; return consumers.length===2 && consumers.every(consumer => consumer.cursor !== undefined); });
    const acknowledgements = await Promise.all(tokens.map(async (credential, index) => {
      const response = await pool.fetch(`${f.origin}/ingest/${credential}`, {
        method: 'POST', headers: { 'content-type': 'application/vnd.apache.arrow.stream' },
        body: tableToIPC(tableFromArrays({ value: new Float64Array([10 + index]) }), 'stream'),
      });
      return response.json();
    }));
    await waitFor(()=>{if(runError)throw runError;return applied.every(rows=>rows.length===2);});
    await manager.close();
    assert.equal(starts, 2); assert.equal(refreshes, 0);
    assert.deepEqual(applied, [[0, 10], [1, 11]]);
    assert.deepEqual(admitted.sort(), [10, 11]);
    assert.deepEqual(acknowledgements, [{ rows: 1 }, { rows: 1 }]);
    assert.deepEqual(consumers.map(consumer => consumer.cursor), [marker(2), marker(2)]);
    assert.equal(f.connections, 1);
    await pool.close();
    assertTransportDisposed(pool);
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('native transport refuses HTTP/1 negotiation before sending credentials', { timeout: 5000 }, async t => {
    const { createServer } = await import('node:https');
    const cert = readFileSync(process.env.SSE_TEST_CERT), requests = [];
    const server = createServer({ cert, key: readFileSync(process.env.SSE_TEST_KEY) }, (req, res) => {
      requests.push(req.headers); res.end();
    });
    server.on('clientError', (_error, socket) => socket.destroy());
    server.listen(0, '127.0.0.1'); await once(server, 'listening');
    const origin = `https://127.0.0.1:${server.address().port}`;
    const pool = createHttp2Fetch({ allowedOrigins: [origin], ca: cert });
    t.after(async () => { await pool.close(); await new Promise(resolve => server.close(resolve)); });
    await assert.rejects(pool.fetch(`${origin}/stream/snapshot`, streamOptions));
    assert.equal(requests.length, 0);
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('bodyless responses cannot retain admission forever by withholding END_STREAM', { timeout: 5000 }, async t => {
    // Node's server automatically ends 204/205 streams, so use a tiny raw peer
    // to exercise a peer that really withholds END_STREAM after final headers.
    const { createServer } = await import('node:tls');
    const cert = readFileSync(process.env.SSE_TEST_CERT), sockets = new Set();
    let requests = 0, resets = 0;
    const frame = (type, flags, id, body = Buffer.alloc(0)) => {
      const head = Buffer.alloc(9); head.writeUIntBE(body.length, 0, 3);
      head[3] = type; head[4] = flags; head.writeUInt32BE(id, 5);
      return Buffer.concat([head, body]);
    };
    const server = createServer({ cert, key: readFileSync(process.env.SSE_TEST_KEY), ALPNProtocols: ['h2'] }, socket => {
      sockets.add(socket); socket.on('error', () => {}); socket.on('close', () => sockets.delete(socket));
      socket.write(frame(4, 0, 0));
      let bytes = Buffer.alloc(0), preface = false;
      socket.on('data', chunk => {
        bytes = Buffer.concat([bytes, chunk]);
        if (!preface) { if (bytes.length < 24) return; bytes = bytes.subarray(24); preface = true; }
        while (bytes.length >= 9) {
          const length = bytes.readUIntBE(0, 3); if (bytes.length < 9 + length) return;
          const type = bytes[3], flags = bytes[4], id = bytes.readUInt32BE(5) & 0x7fffffff;
          bytes = bytes.subarray(9 + length);
          if (type === 4 && !(flags & 1)) socket.write(frame(4, 1, 0));
          if (type === 3) resets++;
          if (type === 1) {
            requests++;
            // HPACK static :status=204; then literal :status=205. END_HEADERS only.
            socket.write(frame(1, 4, id, requests === 1 ? Buffer.from([0x89]) : Buffer.from([0x08, 3, 0x32, 0x30, 0x35])));
          }
        }
      });
    });
    server.listen(0, '127.0.0.1'); await once(server, 'listening');
    const origin = `https://127.0.0.1:${server.address().port}`;
    const pool = createHttp2Fetch({ allowedOrigins: [origin], ca: cert, stallTimeoutMs: 100 });
    t.after(async () => { await pool.close(); for (const socket of sockets) socket.destroy(); await new Promise(resolve => server.close(resolve)); });
    for (const status of [204, 205]) {
      const response = await pool.fetch(`${origin}/stream/owner`);
      assert.equal(response.status, status); assert.equal(response.body, null);
    }
    assert.equal(pool.stats().active, 2);
    await waitFor(() => pool.stats().active === 0 && resets === 2);
    assert.equal(requests, 2);
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('owner probe separates finite snapshots from live admission before dispatch', { timeout: 10000 }, async t => {
    const { spawn } = await import('node:child_process');
    const { tableFromArrays, tableToIPC } = await import('apache-arrow');
    const table = tableFromArrays({ worker: BigInt64Array.of(1n), sequence: BigInt64Array.of(2n), value: BigInt64Array.of(1000002n) });
    const ipc = Buffer.from(tableToIPC(table, 'stream')).toString('base64');
    const schema = Buffer.from(tableToIPC(table.slice(0,0), 'stream')).toString('base64');
    const frame = binaryEvent;
    const { mkdtemp, rm } = await import('node:fs/promises');
    const { existsSync } = await import('node:fs');
    const { tmpdir } = await import('node:os');
    const { join } = await import('node:path');
    const directory = await mkdtemp(join(tmpdir(), 'owner-probe-'));
    t.after(() => rm(directory, { recursive:true, force:true }));
    const readyFile = join(directory, 'ready');
    let live;
    const f = await fixture(t, { handle(stream, headers) {
      if (headers[':path'] === '/stream/owner') {
        stream.respond({ ':status':200, 'content-type':'application/json' });
        stream.end(JSON.stringify({protocol:'boilstream-http-stream-route-v1',endpoint:f.origin}));
      } else if (headers[':path'] === '/stream/v3') {
        live = stream;
        stream.respond({ ':status':200, ...liveHeaders });
        stream.write(frame('live-ready',null,ready));
      } else {
        assert.equal(headers[':path'], '/stream/snapshot');
        stream.respond({ ':status':200, ...binaryHeaders });
        assert.equal(headers['last-event-id'], undefined);
        stream.write(frame('schema',schema));
        stream.end(Buffer.concat([frame('snapshot',ipc),frame('snapshot-complete','{}','r1.base')]));
      }
    } });
    async function probe(mode, expectedRows, cursor) {
      const child = spawn(process.execPath,['test/server.owner.mjs'],{stdio:['pipe','pipe','pipe']});
      t.after(()=>child.kill());
      const out=[], errors=[];
      child.stdout.on('data',chunk=>out.push(chunk));child.stderr.on('data',chunk=>errors.push(chunk));
      const exited = once(child, 'close');
      const endpoint = f.origin + (mode === 'live' ? '/stream/v3' : '/stream/snapshot');
      child.stdin.end(JSON.stringify({endpoint,allowedOrigins:[f.origin],readyFile,
        ca:process.env.SSE_TEST_CERT,token,mode,expectedRows,cursor}));
      if (mode === 'live') {
        await waitFor(() => existsSync(readyFile));
        live.write(frame('schema',schema));
        live.write(frame('batch',ipc,marker(1)));
      }
      const [code] = await exited;
      const stdout=Buffer.concat(out).toString(),stderr=Buffer.concat(errors).toString();
      assert.ok(!stdout.includes(token) && !stderr.includes(token));
      return {code,stdout,stderr};
    }
    const result = await probe('snapshot', [[1,2,1000002]]);
    assert.equal(result.code,0,result.stderr);
    assert.deepEqual(JSON.parse(result.stdout), { cursor:'r1.base', rows:1, snapshots:1, discarded:0, schemas:1 });
    assert.equal(existsSync(readyFile), false);
    const delivery = await probe('live', [[1,2,1000002]]);
    assert.equal(delivery.code, 0, delivery.stderr);
    assert.deepEqual(JSON.parse(delivery.stdout), { cursor:marker(1), rows:1, snapshots:0, discarded:0, schemas:1 });
    const resume = await probe('snapshot', [], 'r1.base');
    assert.equal(resume.code, 1);
    assert.equal(resume.stdout, '');
    const refused=await probe('snapshot',[[1,2,7]]);
    assert.equal(refused.code,1);assert.equal(refused.stdout,'');
    assert.equal(refused.stderr,'application_failed\n');
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('owned soak driver shares H2, checks exact rows and never retries ambiguous ingestion', { timeout:15000 }, async t => {
    const { spawn } = await import('node:child_process');
    const { mkdtemp, writeFile, readFile, rm } = await import('node:fs/promises');
    const { tmpdir } = await import('node:os');
    const { join } = await import('node:path');
    const { setTimeout:sleep } = await import('node:timers/promises');
    const { tableFromArrays, tableFromIPC, tableToIPC, Table, RecordBatch, Schema } = await import('apache-arrow');
    const arrow = rows => {
      const inferred=tableFromArrays(Object.fromEntries(['worker','sequence','value'].map(
        key=>[key,BigInt64Array.from(rows,row=>row[key])])));
      const schema=new Schema(inferred.schema.fields.map(field=>field.clone({nullable:true})));
      return new Table(inferred.batches.map(batch=>new RecordBatch(schema,batch.data)));
    };
    const frame = (kind, table, cursor) => binaryEvent(kind, table === null ? undefined : tableToIPC(table,'stream'), cursor);
    for (const fault of [null,'row','ack']) {
      const directory=await mkdtemp(join(tmpdir(),'sse-soak-'));t.after(()=>rm(directory,{recursive:true,force:true}));
      await writeFile(join(directory,'control.json'),JSON.stringify({start:false,stop:false}));
      await writeFile(join(directory,'producer.json'),'[]');
      const streams=new Set(),timingStreams=new WeakSet(),rows=[];let posts=0;
      const f=await fixture(t,{handle(stream,headers){
        if (headers[':path']==='/stream/owner') {
          stream.respond({':status':200,'content-type':'application/json'});
          stream.end(JSON.stringify({protocol:'boilstream-http-stream-route-v1',endpoint:f.origin}));
        } else if (headers[':method']==='POST') {
          posts++;const chunks=[];stream.on('data',chunk=>chunks.push(chunk));
          stream.on('end',()=>{
            if (fault==='ack') { stream.respond({':status':421});stream.end('{}');return; }
            const table=tableFromIPC(Buffer.concat(chunks));const incoming=table.toArray();
            // The product's CREATE TABLE declares nullable BIGINT columns.
            if (table.schema.fields.some(field=>!field.nullable)) {
              stream.respond({':status':400});stream.end('{}');return;
            }
            rows.push(...incoming);
            const wire=fault==='row'?arrow(incoming.map(row=>({...row,value:999n}))):table;
            for (const subscriber of streams) {
              if (timingStreams.has(subscriber) && headers['x-boilstream-timing'] === '1')
                subscriber.write(binaryEvent('timing', JSON.stringify({version:2,cursor:marker(rows.length),
                  samples:[{row_start:0,rows:table.numRows,ingress_to_live_enqueue_us:100,pipeline_us:[10,20,30,40]}]})));
              subscriber.write(frame('batch',wire,marker(rows.length)));
            }
            stream.respond({':status':200,'x-boilstream-diagnostic-id':String(posts)});
            stream.end(JSON.stringify({status:'success',rows:table.numRows}));
          });
        } else {
          const schema = frame('schema',arrow([{worker:0n,sequence:0n,value:0n}]).slice(0,0));
          if (headers[':path'] === '/stream/snapshot') {
            assert.equal(headers['last-event-id'], undefined);
            stream.respond({':status':200,...binaryHeaders});
            stream.write(schema);
            if (rows.length) stream.write(frame('snapshot',arrow(rows)));
            stream.end(frame('snapshot-complete',null,'r1.'+rows.length));
            return;
          }
          assert.equal(headers[':path'], '/stream/v3');
          stream.respond({':status':200,...liveHeaders});
          stream.write(frame('live-ready',null,ready));
          stream.write(schema);
          const heartbeat=setInterval(()=>stream.write(binaryEvent('heartbeat')),10);
          if (headers['x-boilstream-timing'] === '1') timingStreams.add(stream);
          streams.add(stream);stream.on('close',()=>{clearInterval(heartbeat);streams.delete(stream);});
        }
      }});
      const child=spawn(process.execPath,['test/server.soak.mjs'],{stdio:['pipe','pipe','pipe']});
      t.after(()=>child.kill());const out=[],errors=[];
      child.stdout.on('data',chunk=>out.push(chunk));child.stderr.on('data',chunk=>errors.push(chunk));
      const exited=once(child,'close');
      child.stdin.end(JSON.stringify({index:0,subscriptions:2,start:0,batches:20,size:2,intervalMs:30,
        reconnectMs:150,slowMs:100,slowEveryMs:200,stallTimeoutMs:50,directory,endpoint:f.origin+'/stream/v3',
        allowedOrigins:[f.origin],ingestEndpoint:f.origin,ca:process.env.SSE_TEST_CERT,token,ingestToken:token,serverTiming:true}));
      const readyDeadline=Date.now()+5000;
      for (;;) {
        try { await readFile(join(directory,'ready-0.json'));break; } catch(error) { if(error.code!=='ENOENT')throw error; }
        assert.equal(child.exitCode,null,Buffer.concat(errors).toString());
        assert.ok(Date.now()<readyDeadline);await sleep(10);
      }
      await writeFile(join(directory,'control.json'),JSON.stringify({start:true,stop:false,startedAt:Date.now()}));
      const [code]=await exited;
      const stdout=Buffer.concat(out).toString(),stderr=Buffer.concat(errors).toString();
      assert.ok(!stdout.includes(token)&&!stderr.includes(token));
      if (fault) {
        assert.equal(code,1);assert.equal(stdout,'');assert.ok(posts>=1);
        if(fault==='ack')assert.equal(posts,1);
      } else {
        const diagnostic=await readFile(join(directory,'failure-0.json'),'utf8').catch(()=> '');
        assert.equal(code,0,stderr+diagnostic);const result=JSON.parse(stdout);
        assert.equal(result.end,40);assert.equal(result.accepted,40);assert.equal(posts,20);
        assert.equal(result.exact,true);assert.equal(result.disposed,true);
        assert.ok(result.reconnects>0 && result.pauses>0 && result.recoveries>0);
        assert.equal(f.connections,1);assert.equal(result.maximumSessions,1);
        assert.ok(result.deliveryMs.count>0 && result.slowDeliveryMs.count>0);
        const timings=JSON.parse(await readFile(join(directory,'request-timing-0.json'),'utf8'));
        assert.equal(timings.requests.length,20);assert.equal(timings.transport.length,100);
        assert.deepEqual(timings.requests.map(row=>row.serverOperation),Array.from({length:20},(_,i)=>String(i+1)));
        assert.ok(timings.requests.every(row=>row.fetchToAckMs>=row.headersMs && row.clientFileMs>=0));
        assert.ok(timings.delivery.length>0);
        assert.ok(timings.delivery.every(row=>row.samples[0].ingress_to_live_enqueue_us===100));
        assert.ok(timings.delivery.every(row=>row.samples.every(sample=>
          Number.isSafeInteger(sample.firstSequence) && sample.firstSequence>=0 && sample.firstSequence<40)));
        assert.ok(!JSON.stringify(timings).includes(token));
      }
    }
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('request timing observers cannot spend an H2 stream credit twice', { timeout: 5000 }, async t => {
    const f = await fixture(t, { settings: { maxConcurrentStreams: 2 } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxPending: 1 });
    t.after(() => pool.close());
    const live = await pool.fetch(f.origin + '/stream/v3', streamOptions);
    const timing = channel('boilstream.http2.request');
    let sibling;
    const capture = ({ phase }) => {
      if (phase !== 'queued') return;
      timing.unsubscribe(capture);
      sibling = pool.fetch(f.origin + '/second', { method: 'POST', body: '2' });
    };
    timing.subscribe(capture); t.after(() => timing.unsubscribe(capture));
    const held = await pool.fetch(f.origin + '/first', { method: 'POST', body: '1' });
    assert.ok(sibling);
    assert.equal(pool.stats().active, 2);
    assert.equal(pool.stats().pending, 1);
    assert.equal(await held.text(), '{}');
    assert.equal(await (await sibling).text(), '{}');
    assert.deepEqual(f.requests.map(h => h[':path']), ['/stream/v3', '/first', '/second']);
    assert.equal(f.connections, 1);
    await live.body.cancel();
    await pool.close();
    assertTransportDisposed(pool);
  });

  test('request timing attributes queued transport waits without credentials', { timeout: 5000 }, async t => {
    const events = [], timing = channel('boilstream.http2.request');
    const capture = value => events.push(value);
    timing.subscribe(capture); t.after(() => timing.unsubscribe(capture));
    const f = await fixture(t, { settings: { maxConcurrentStreams: 0 } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert });
    t.after(() => pool.close());
    const connection = once(f.server, 'session');
    const pending = pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST',
      headers: { authorization: `Bearer ${token}` }, body: new Uint8Array([1, 2, 3]) });
    const [session] = await connection;
    await turn();
    assert.deepEqual(events.map(event => event.phase), ['queued']);
    await settings(session, { maxConcurrentStreams: 1 });
    assert.equal(await (await pending).text(), '{}');
    await pool.close();
    const phases = events.map(event => event.phase);
    for (const phase of ['queued', 'stream_start', 'upload_finished', 'response_headers', 'response_end'])
      assert.equal(phases.filter(value => value === phase).length, 1);
    assert.equal(new Set(events.map(event => event.id)).size, 1);
    assert.ok(events.every(event => Number.isFinite(event.elapsedMs) && event.elapsedMs >= 0));
    const elapsed = phase => events.find(event => event.phase === phase).elapsedMs;
    assert.ok(elapsed('stream_start') >= elapsed('queued'));
    assert.ok(elapsed('response_headers') >= elapsed('stream_start'));
    assert.ok(elapsed('response_end') >= elapsed('response_headers'));
    assert.equal(events.find(event => event.phase === 'response_headers').status, 200);
    assert.ok(!JSON.stringify(events).includes(token));
    assert.ok(!JSON.stringify(events).includes(f.origin));
    assertTransportDisposed(pool);
  });

  test('request timing correlates an ingestion refusal without retrying its POST', { timeout: 5000 }, async t => {
    const events = [], timing = channel('boilstream.http2.request');
    const capture = value => events.push(value);
    timing.subscribe(capture); t.after(() => timing.unsubscribe(capture));
    const f = await fixture(t, { handle(stream) {
      stream.respond({ ':status': 503, 'x-boilstream-diagnostic-id': '42' });
      stream.resume(); stream.on('end', () => stream.end('{}'));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert });
    t.after(() => pool.close());
    const response = await pool.fetch(`${f.origin}/ingest/${token}`, { method: 'POST', body: 'test' });
    assert.equal(response.status, 503);
    await response.text(); await pool.close();
    const headers = events.filter(event => event.phase === 'response_headers');
    assert.equal(headers.length, 1);
    assert.equal(headers[0].status, 503);
    assert.equal(headers[0].serverOperation, '42');
    assert.equal(f.requests.length, 1);
    assert.ok(!JSON.stringify(events).includes(token));
    assertTransportDisposed(pool);
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('concurrent finite owner replies survive END_STREAM before body consumption', { timeout: 10000 }, async t => {
    const f = await fixture(t, { handle(stream, headers) {
      stream.respond({ ':status': 200, 'content-type': 'application/json' });
      stream.end(JSON.stringify({ endpoint: f.origin, ordinal: headers['x-ordinal'] }));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxStreams: 16 });
    t.after(() => pool.close());
    for (let step = 0; step < 20; step++) {
      const tasks = Array.from({ length: 16 }, async (_, i) => {
        const ordinal = String(step * 16 + i);
        const url = i % 2 ? '/stream/owner' : '/ingest/' + token;
        const response = await pool.fetch(f.origin + url, { headers: { 'x-ordinal': ordinal } });
        if (i % 3) await turn();
        assert.deepEqual(await response.json(), { endpoint: f.origin, ordinal });
      });
      await Promise.all(tasks);
    }
    await waitFor(() => pool.stats().active === 0);
    assert.equal(f.connections, 1);
    assert.equal(f.requests.length, 320);
    assert.equal(pool.stats().counters.resets, 0);
    await pool.close();
    assertTransportDisposed(pool);
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('two parallel V3 opens, a write and snapshot coverage share three H2 slots', { timeout: 5000 }, async t => {
    const { BoilStreamLiveConsumer, BoilStreamSnapshotConsumer } = await import('boilstream-consumer');
    const { tableFromArrays, tableToIPC } = await import('apache-arrow');
    const schema = tableToIPC(tableFromArrays({ value: new Float64Array(0) }), 'stream');
    const liveIdentity = 'g1i.' + Buffer.alloc(37, 1).toString('base64url');
    const cut = 'g1r.' + Buffer.alloc(4438, 2).toString('base64url');
    const starts = [], paths = [], ids = [];
    const f = await fixture(t, { settings: { maxConcurrentStreams: 3 }, handle(stream, headers) {
      ids.push(stream.id);
      paths.push(headers[':path']);
      if (headers[':path'] === '/stream/v3') {
        starts.push(stream);
        // No response headers until both requests are in flight.
        if (starts.length === 2) for (const live of starts) {
          live.respond({ ':status': 200, ...liveHeaders, 'x-boilstream-live-identity': liveIdentity });
          live.write(binaryEvent('live-ready', null, liveIdentity));
        }
      } else if (headers[':path'] === '/stream/snapshot') {
        stream.respond({ ':status': 200, ...binaryHeaders, 'x-boilstream-live-identity': liveIdentity });
        stream.write(binaryEvent('schema', schema));
        stream.write(binaryEvent('snapshot-complete', null, cut)); // deliberately withhold END_STREAM
      } else {
        stream.resume();
        stream.once('end', () => {
          stream.respond({ ':status': 200, 'content-type': 'application/json' });
          stream.end(headers[':path'] === '/stream/coverage' ? '{"covered":[]}' : '{"rows":1}');
        });
      }
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxStreams: 3, requestTimeoutMs: 1000 });
    t.after(() => pool.close());
    const access = { fetch: pool.fetch, maxRetries: 0, onRefreshRequired() {},
      ownerRouting: { allowedOrigins: [], initialOwner: f.origin } };
    const owners = [], grants = [token, 'b'.repeat(64)];
    const clients = grants.map((grant, i) => new BoilStreamLiveConsumer(f.origin + '/stream/v3', {
      ...access, getToken: () => grant, onBatch() {},
      onLiveStart(info) { owners[i] = info.ownerOrigin; },
    }));
    t.after(() => clients.forEach(c => c.close()));
    const runs = clients.map(c => c.run());
    t.after(() => Promise.allSettled(runs));
    await waitFor(() => owners[0] && owners[1]);
    assert.deepEqual(owners, [f.origin, f.origin]);
    const ack = await pool.fetch(f.origin + '/ingest', { method: 'POST',
      body: tableToIPC(tableFromArrays({ value: Float64Array.of(42) }), 'stream') });
    assert.deepEqual(await ack.json(), { rows: 1 });
    const snapshot = new BoilStreamSnapshotConsumer(f.origin + '/stream/snapshot', {
      ...access, ownerRouting: { allowedOrigins: [], initialOwner: owners[0] }, getToken: () => token,
      onSnapshotStart() {}, onSnapshotDiscard() {}, onSnapshot() {},
      async onSnapshotComplete(cursor) {
        assert.deepEqual(await snapshot.compareCoverage(cursor, []), []);
      },
    });
    await snapshot.run();
    assert.equal(snapshot.cursor, cut);
    assert.deepEqual(paths, ['/stream/v3', '/stream/v3', '/ingest', '/stream/snapshot', '/stream/coverage']);
    assert.deepEqual(ids, [1, 3, 5, 7, 9]);
    assert.equal(f.connections, 1);
    assert.deepEqual(f.requests.map(h => h.authorization), grants.map(g => 'Bearer ' + g)
      .concat([undefined, 'Bearer ' + token, 'Bearer ' + token]));
    assert.ok(starts.every(s => !s.closed));
    clients.forEach(c => c.close());
    await Promise.all(runs);
    await pool.close();
    assertTransportDisposed(pool);
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('preconnect overlaps login without sending HTTP, evicting an owner or consuming a credit', { timeout: 5000 }, async t => {
    const f = await fixture(t), other = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin, other.origin], ca: f.cert, maxOrigins: 1 });
    t.after(() => pool.close());
    for (const bad of [f.origin + '/stream/v3', 'https://other.invalid', f.origin + '?token']) {
      assert.throws(() => pool.preconnect(bad), { code: 'invalid_endpoint' });
    }
    pool.preconnect(f.origin);
    pool.preconnect(f.origin + '/');
    pool.preconnect(other.origin);
    await waitFor(() => pool.stats().accepting === 1);
    assert.equal(pool.stats().counters.streamsCreated, 0);
    assert.equal(f.requests.length + other.connections, 0);
    const responses = await Promise.all([0, 1].map(() => pool.fetch(f.origin + '/stream/v3', streamOptions)));
    assert.equal(f.connections, 1);
    assert.equal(f.streams.length, 2);
    await Promise.all(responses.map(r => r.body.cancel()));
    await pool.close();
    assert.throws(() => pool.preconnect(f.origin), { code: 'pool_closed' });
    assertTransportDisposed(pool);
  });

  test('preconnect races real traffic, expires idle, and closes during handshake', { timeout: 5000 }, async t => {
    const f = await fixture(t);
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, idleTimeoutMs: 100 });
    t.after(() => pool.close());
    pool.preconnect(f.origin);
    const reply = await pool.fetch(f.origin + '/stream/owner');
    assert.equal(await reply.text(), '{}');
    assert.equal(f.connections, 1);
    await waitFor(() => pool.stats().origins === 0 && pool.stats().sessions === 0);
    pool.preconnect(f.origin);
    await pool.close();
    assertTransportDisposed(pool);
  });
}

if (!process.env.SSE_TEST_UNTRUSTED) {
  test('N concurrent promises receive independent reversed responses while V3 stays open', { timeout: 5000 }, async t => {
    const n = 16, waiting = [], received = [];
    let live;
    const f = await fixture(t, { settings: { maxConcurrentStreams: n + 1 }, handle(stream, headers) {
      if (headers[':path'] === '/stream/v3') {
        live = stream;
        stream.respond({ ':status': 200, ...liveHeaders });
        stream.write(binaryEvent('live-ready', null, ready));
        return;
      }
      const index = Number(headers['x-index']);
      received.push({ index, id: stream.id, session: stream.session });
      waiting[index] = stream;
      if (received.length !== n) return;
      for (let i = n - 1; i >= 0; --i) {
        if (i === 3) { waiting[i].close(constants.NGHTTP2_CANCEL); continue; }
        waiting[i].respond({ ':status': i === 9 ? 429 : 200 });
        waiting[i].end(String(i));
      }
      live.write(binaryEvent('heartbeat'));
    } });
    const pool = createHttp2Fetch({ allowedOrigins: [f.origin], ca: f.cert, maxStreams: n + 1, requestTimeoutMs: 1500 });
    t.after(() => pool.close());
    const subscription = await pool.fetch(f.origin + '/stream/v3', { headers: { accept: liveHeaders['content-type'] } });
    const reader = subscription.body.getReader();
    assert.deepEqual(Buffer.from((await reader.read()).value), binaryEvent('live-ready', null, ready));
    const tasks = Array.from({ length: n }, async (_, index) => {
      const response = await pool.fetch(f.origin + '/stream/owner', { headers: { 'x-index': String(index) } });
      return [response.status, await response.text()];
    });
    const results = await Promise.allSettled(tasks);
    assert.equal(f.connections, 1);
    assert.equal(received.length, n);
    assert.equal(new Set(received.map(r => r.id)).size, n);
    assert.ok(received.every(r => r.session === live.session && r.id !== live.id));
    for (const [i, result] of results.entries()) {
      if (i === 3) assert.equal(result.status, 'rejected');
      else assert.deepEqual(result, { status: 'fulfilled', value: [i === 9 ? 429 : 200, String(i)] });
    }
    assert.deepEqual(Buffer.from((await reader.read()).value), binaryEvent('heartbeat'));
    await reader.cancel();
    await pool.close();
    assertTransportDisposed(pool);
  });
}
