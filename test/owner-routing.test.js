import assert from 'node:assert/strict';
import { test } from 'node:test';
import { BoilStreamSnapshotConsumer } from 'boilstream-consumer';

const seed = 'https://seed.example/stream/v3';
const owner = 'https://owner.example';
const marker = 'g1l.' + 'A'.repeat(50);
const token = 'a'.repeat(64);
const options = overrides => ({
  mode: 'live', onLiveStart() {}, format: 'sse', // Explicit legacy-wire coverage. Binary has its own framing tests.
  getToken: () => token,
  onSnapshotStart() {}, onSnapshot() {}, onSnapshotComplete() {},
  onSnapshotDiscard() {}, onBatch() {}, onRefreshRequired() {},
  retryMinMs: 1, retryMaxMs: 1, ioTimeoutMs: 100, maxRetries: 0,
  ownerRouting: { allowedOrigins: [owner] }, ...overrides,
});
const route = endpoint => Response.json({ protocol: 'boilstream-http-stream-route-v1', endpoint });

test('discover with the attempt credential before opening the authorized owner', { timeout: 2000 }, async () => {
  const requests = [], credentials = [];
  const consumer = new BoilStreamSnapshotConsumer(seed, options({
    getToken(context) { credentials.push(context.unauthorized); return token; },
    fetch: async (url, init) => {
      requests.push({ url, init });
      if (url === 'https://seed.example/stream/owner') return route(owner);
      assert.equal(url, `${owner}/stream/v3`);
      return new Response(null, { status: 503 });
    },
  }));
  await assert.rejects(consumer.run(), { code: 'retry_exhausted' });
  assert.deepEqual(credentials, [false]);
  assert.deepEqual(requests.map(r => r.url), ['https://seed.example/stream/owner', `${owner}/stream/v3`]);
  for (const { init } of requests) {
    assert.equal(new Headers(init.headers).get('authorization'), `Bearer ${token}`);
    assert.equal(init.credentials, 'omit');
    assert.equal(init.redirect, 'error');
    assert.equal(init.cache, 'no-store');
    assert.ok(init.signal.aborted);
  }
});

import { canonicalHttpsOrigin, trustedOwnerOrigin, responseAction, retryDelayMs } from '../src/stream-routing.js';

test('canonical origins must be explicit HTTPS authorities inside the trusted deployment', () => {
  const trusted = new Set([owner, 'https://[::1]:9443']);
  for (const [value, expected] of [
    ['HTTPS://OWNER.EXAMPLE:443/', owner], ['https://[::1]:9443/', 'https://[::1]:9443'],
    ['https://outside.example', null], ['https://owner.example:8443', null],
    ['https://owner.example/path/..', null], ['https://owner.example/.', null],
    ['https://owner.example?', null], ['https://owner.example#', null],
    ['https://owner.example:0', null], ['https://owner.example:', null],
    ['https://user@owner.example', null], ['https://@owner.example', null],
    ['http://owner.example', null], ['//owner.example', null],
    [' https://owner.example', null], ['https://owner.example\n', null],
    ['https:\\owner.example', null], [null, null], [42, null],
  ]) assert.equal(trustedOwnerOrigin(value, trusted), expected, String(value));
  assert.equal(canonicalHttpsOrigin('https://outside.example'), 'https://outside.example');
});

test('status and retry decisions are pure and bounded by the caller', () => {
  for (const [status, action] of [[200,'accept'],[401,'reauthenticate'],[421,'retry'],[429,'retry'],
    [502,'retry'],[503,'retry'],[504,'retry'],[301,'refuse'],[403,'refuse'],[404,'refuse'],[500,'refuse']]) {
    assert.equal(responseAction(status), action);
  }
  assert.equal(retryDelayMs('17', '1', 0), 17);
  assert.equal(retryDelayMs('invalid', '2', 0), 2000);
  assert.equal(retryDelayMs(null, 'Thu, 01 Jan 1970 00:00:03 GMT', 1000), 2000);
  assert.equal(retryDelayMs(null, 'Thu, 01 Jan 1970 00:00:00 GMT', 1000), 0);
  assert.equal(retryDelayMs('-1', null, 0), 0);
  assert.equal(retryDelayMs(null, '9999999999999999999999999', 0), 0);
});

test('421 rediscovery and repeated owner moves retain the applied cursor within one retry budget', { timeout: 2000 }, async () => {
  const other = 'https://other.example', calls = [], tokens = [];
  let discoveries = 0, refreshed = 0;
  const consumer = new BoilStreamSnapshotConsumer(seed, options({
    cursor: marker, maxRetries: 2, ownerRouting: { allowedOrigins: [owner, other] },
    getToken(context) { tokens.push(context.unauthorized); return token; },
    onRefreshRequired() { refreshed++; },
    fetch: async (url, init) => {
      calls.push([url, new Headers(init.headers).get('last-event-id')]);
      if (url.endsWith('/owner')) return route(++discoveries === 2 ? other : owner);
      return new Response(null, { status: 421 });
    },
  }));
  await assert.rejects(consumer.run(), { code: 'retry_exhausted' });
  assert.deepEqual(calls, [
    ['https://seed.example/stream/owner', null], [`${owner}/stream/v3`, marker],
    ['https://seed.example/stream/owner', null], [`${other}/stream/v3`, marker],
    ['https://seed.example/stream/owner', null], [`${owner}/stream/v3`, marker],
  ]);
  assert.deepEqual(tokens, [false, false, false]);
  assert.equal(refreshed, 0);
  assert.equal(consumer.cursor, marker);
});

for (const stage of ['discovery', 'stream']) {
  for (const status of [401, 403]) {
    test(`${status} at ${stage} never probes another origin; 401 has one token refresh`, { timeout: 2000 }, async () => {
      const calls = [], tokens = []; let disposed = 0, refreshed = 0;
      const consumer = new BoilStreamSnapshotConsumer(seed, options({
        cursor: marker, maxRetries: 8,
        getToken(context) { tokens.push(context.unauthorized); return token; },
        onRefreshRequired() { refreshed++; },
        fetch: async (url, init) => {
          calls.push(url);
          if (stage === 'stream' && url.endsWith('/owner')) return route(owner);
          return new Response(new ReadableStream({ cancel() { disposed++; } }), { status });
        },
      }));
      await assert.rejects(consumer.run(), { code: status === 401 ? 'authentication_failed' : 'http_refused' });
      const target = stage === 'discovery' ? 'https://seed.example/stream/owner' : `${owner}/stream/v3`;
      assert.deepEqual(calls, [...(stage === 'stream' ? ['https://seed.example/stream/owner'] : []),
        target, ...(status === 401 ? [target] : [])]);
      assert.deepEqual(tokens, status === 401 ? [false, true] : [false]);
      assert.equal(disposed, status === 401 ? 2 : 1);
      assert.equal(consumer.cursor, undefined);
      assert.equal(refreshed, 1);
    });
  }
}

for (const [name, response] of [
  ['untrusted origin', () => route('https://outside.example')],
  ['path', () => route(`${owner}/private`)],
  ['protocol', () => Response.json({ protocol: 'old', endpoint: owner })],
  ['missing body', () => new Response(null, { headers: { 'content-type': 'application/json' } })],
  ['wrong content type', () => new Response('{}')],
  ['broken JSON', () => new Response('{', { headers: { 'content-type': 'application/json' } })],
  ['large body', () => new Response(' '.repeat(4097), { headers: { 'content-type': 'application/json' } })],
  ['incomplete UTF8', () => new Response(new Uint8Array([0xe2]), { headers: { 'content-type': 'application/json' } })],
]) {
  test(`invalid discovery ${name} stops before sending a token to any owner`, { timeout: 2000 }, async () => {
    let requests = 0;
    const consumer = new BoilStreamSnapshotConsumer(seed, options({
      fetch: async url => { requests++; assert.equal(url, 'https://seed.example/stream/owner'); return response(); },
    }));
    await assert.rejects(consumer.run(), { code: 'invalid_owner_route' });
    assert.equal(requests, 1);
  });
}

for (const phase of ['fetch', 'body']) {
  test(`close during discovery ${phase} cancels work without refreshing the application`, { timeout: 2000 }, async () => {
    let entered, signal, cancelled = 0;
    const started = new Promise(resolve => { entered = resolve; });
    const consumer = new BoilStreamSnapshotConsumer(seed, options({
      onRefreshRequired() { assert.fail('close invalidated application state'); },
      fetch: async (_url, init) => {
        signal = init.signal;
        entered();
        if (phase === 'fetch') return new Promise((_, reject) => signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true }));
        return new Response(new ReadableStream({ cancel() { cancelled++; } }), { headers: { 'content-type': 'application/json' } });
      },
    }));
    const running = consumer.run();
    await started;
    consumer.close();
    await running;
    assert.ok(signal.aborted);
    if (phase === 'body') assert.equal(cancelled, 1);
  });
}

test('one finite discovery deadline bounds a stalled body and releases it', { timeout: 2000 }, async () => {
  let cancelled = 0;
  const consumer = new BoilStreamSnapshotConsumer(seed, options({
    cursor: marker, ioTimeoutMs: 20,
    fetch: async () => new Response(new ReadableStream({ cancel() { cancelled++; } }),
      { headers: { 'content-type': 'application/json' } }),
  }));
  await assert.rejects(consumer.run(), { code: 'retry_exhausted' });
  assert.equal(cancelled, 1);
  assert.equal(consumer.cursor, marker);
});

test('transient refresh failures stay pinned to the refusing owner until success or explicit 421', { timeout: 2000 }, async () => {
  const other = 'https://other.example', calls = []; let discovery = 0, stream = 0;
  const consumer = new BoilStreamSnapshotConsumer(seed, options({
    cursor: marker, maxRetries: 3, ownerRouting: { allowedOrigins: [owner, other] },
    fetch: async url => {
      calls.push(url);
      if (url.endsWith('/owner')) return route(++discovery === 1 ? owner : other);
      return new Response(null, { status: [401, 503, 421, 503][stream++] });
    },
  }));
  await assert.rejects(consumer.run(), { code: 'retry_exhausted' });
  assert.deepEqual(calls, ['https://seed.example/stream/owner', `${owner}/stream/v3`,
    `${owner}/stream/v3`, `${owner}/stream/v3`, 'https://seed.example/stream/owner', `${other}/stream/v3`]);
  assert.equal(consumer.cursor, marker);
});

test('first reconnect and server-directed retries spread within the configured budget', async () => {
  const { reconnectDelayMs } = await import('../src/stream-routing.js');
  const delay = (attempt, floor, fraction) => reconnectDelayMs(500, 30000, attempt, floor, fraction);
  assert.equal(delay(1, 0, 0), 500);
  assert.equal(delay(1, 0, 0.5), 750);
  assert.equal(delay(1, 1000, 0), 1000);
  assert.equal(delay(1, 1000, 0.5), 1250);
  assert.equal(delay(2, 1000, 0.5), 1500);
  assert.equal(delay(100, 29000, 0.5), 29500);
  assert.equal(delay(1, 45000, 0), 30000);
  assert.equal(delay(1, 30000, 0.5), 30500);
  assert.equal(delay(1, 45000, 0.9), 30900);
  assert.equal(reconnectDelayMs(1, 1, 8, 0, 0.99), 1);
});

test('one discovery per attempt, sharing only workspace seed preference', async () => {
  const { DiscoverySeeds } = await import('../src/index.js');
  const seeds = new DiscoverySeeds(), calls = [];
  const read = (pool, maxRetries) => new BoilStreamSnapshotConsumer(seed, options({
    maxRetries, ownerRouting: { seeds: pool, allowedOrigins: [owner, 'https://other.example'] },
    fetch: async url => { calls.push(new URL(url).origin); return new Response(null, {status:503}); },
  })).run();
  await assert.rejects(read(seeds, 1), {code:'retry_exhausted'});
  await assert.rejects(read(seeds, 0), {code:'retry_exhausted'});
  await assert.rejects(read(new DiscoverySeeds(), 0), {code:'retry_exhausted'});
  assert.deepEqual(calls, ['https://seed.example',owner,'https://other.example','https://seed.example']);
});
