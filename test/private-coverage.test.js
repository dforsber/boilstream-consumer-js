import test from 'node:test';
import assert from 'node:assert/strict';
import { BoilStreamSnapshotConsumer } from '../src/index.js';
const history = `g1r.${Buffer.alloc(4438, 2).toString('base64url')}`;
const live = n => `g1l.${Buffer.alloc(37, n).toString('base64url')}`;
const options = overrides => ({ getToken: () => 'a'.repeat(64), maxRetries: 0,
  retryMinMs: 1, retryMaxMs: 1, ioTimeoutMs: 100,
  onSnapshotStart() {}, onSnapshot() {}, onSnapshotComplete() {}, onSnapshotDiscard() {},
  onBatch() {}, onRefreshRequired() {}, ...overrides });
const client = overrides => new BoilStreamSnapshotConsumer('https://owner.example/stream/v2', options(overrides));

test('authenticated private coverage preserves order, duplicates and caller state', async () => {
  const markers = [live(1), live(2), live(1)];
  let input, transport;
  const c = client({ cursor: history, fetch: async (url, init) => {
    assert.equal(url, 'https://owner.example/stream/coverage'); transport = init;
    input = JSON.parse(init.body); return Response.json({ covered: [true, false, true] });
  } });
  const result = await c.compareCoverage(history, markers);
  assert.deepEqual(result, [true, false, true]);
  assert.deepEqual(input, { history, live: markers });
  assert.equal(transport.method, 'POST'); assert.equal(transport.redirect, 'error');
  assert.equal(transport.credentials, 'omit'); assert.equal(transport.cache, 'no-store');
  assert.equal(new Headers(transport.headers).get('authorization'), `Bearer ${'a'.repeat(64)}`);
  assert.equal(c.cursor, history); assert.equal(c.schema, null);
});

test('coverage rejects malformed and excessive inputs before network or credentials', async () => {
  let calls = 0;
  const c = client({ getToken() { calls++; return 'a'.repeat(64); }, fetch() { assert.fail(); } });
  for (const [cut, markers] of [[history, Array(2049).fill(live(1))], [history, [live(1), 'g1i.' + 'A'.repeat(50)]],
    [history.slice(0, -1), []], ['r1.public', []], [history, null], [history, Array(1)]]) {
    await assert.rejects(c.compareCoverage(cut, markers), { code: 'invalid_coverage' });
  }
  assert.equal(calls, 0);
});

test('coverage bounds and validates the entire response before returning any result', async () => {
  for (const reply of [() => Response.json({ covered: [true] }), () => Response.json({ covered: [true, 1] }),
    () => Response.json({ covered: [true, false], extra: 1 }), () => new Response('{'),
    () => new Response(' '.repeat(32769), { headers: { 'content-type': 'application/json' } }),
    () => Response.json({ covered: [true, false] }, { status: 403 })]) {
    const c = client({ cursor: history, fetch: async () => reply() });
    await assert.rejects(c.compareCoverage(history, [live(1), live(2)]));
    assert.equal(c.cursor, history, 'finite operation changed stream acknowledgement');
  }
});

test('coverage shares authenticated owner discovery, retry limits and one token refresh', async () => {
  const calls = [], auth = [];
  let posts = 0;
  const c = client({ maxRetries: 3, ownerRouting: { allowedOrigins: ['https://new.example'] },
    getToken({ unauthorized }) { auth.push(unauthorized); return 'a'.repeat(64); },
    fetch: async url => {
      calls.push(url);
      if (url.endsWith('/owner')) return Response.json({ protocol: 'boilstream-http-stream-route-v1', endpoint: 'https://new.example' });
      return ++posts === 1 ? new Response(null, { status: 401 })
        : posts === 2 ? new Response(null, { status: 421 }) : Response.json({ covered: [true] });
    },
  });
  assert.deepEqual(await c.compareCoverage(history, [live(1)]), [true]);
  assert.deepEqual(auth, [false, true, false]);
  assert.deepEqual(calls, ['https://owner.example/stream/v2/owner', 'https://new.example/stream/coverage',
    'https://new.example/stream/coverage', 'https://owner.example/stream/v2/owner', 'https://new.example/stream/coverage']);
});

test('close cancels finite coverage and rejects concurrent comparisons', async () => {
  let entered, cancelled = 0;
  const started = new Promise(resolve => { entered = resolve; });
  const c = client({ fetch: async () => {
    entered(); return new Response(new ReadableStream({ cancel() { cancelled++; } }), { headers: { 'content-type': 'application/json' } });
  } });
  const pending = c.compareCoverage(history, [live(1)]);
  await started;
  await assert.rejects(c.compareCoverage(history, []), { code: 'coverage_in_progress' });
  c.close(); await assert.rejects(pending, { code: 'closed' }); assert.equal(cancelled, 1);
});


test('coverage transient auth retry stays pinned and a second 401 stops without origin probing', async () => {
  const calls = [];
  let posts = 0;
  const c = client({ maxRetries: 5, ownerRouting: { allowedOrigins: ['https://new.example'] },
    fetch: async url => {
      calls.push(url);
      if (url.endsWith('/owner')) return Response.json({ protocol: 'boilstream-http-stream-route-v1', endpoint: 'https://new.example' });
      return new Response(null, { status: [401, 503, 401, 401][posts++] });
    },
  });
  await assert.rejects(c.compareCoverage(history, []), { code: 'authentication_failed' });
  assert.deepEqual(calls, ['https://owner.example/stream/v2/owner', ...Array(4).fill('https://new.example/stream/coverage')]);
});

test('coverage validates empty and maximum batches and snapshots mutable caller input before awaiting', async () => {
  for (const count of [0, 2048]) {
    const markers = Array(count).fill(live(1));
    const c = client({ fetch: async (_url, init) => {
      assert.deepEqual(JSON.parse(init.body).live, Array(count).fill(live(1)));
      return Response.json({ covered: Array(count).fill(true) });
    } });
    const pending = c.compareCoverage(history, markers);
    markers.fill('untrusted replacement');
    assert.deepEqual(await pending, Array(count).fill(true));
  }
});

test('coverage rejects untrusted routes before credentials reach another origin', async () => {
  let calls = 0;
  const c = client({ ownerRouting: { allowedOrigins: [] }, fetch: async url => {
    calls++; assert.equal(url, 'https://owner.example/stream/v2/owner');
    return Response.json({ protocol: 'boilstream-http-stream-route-v1', endpoint: 'https://untrusted.example' });
  } });
  await assert.rejects(c.compareCoverage(history, [live(1)]), { code: 'invalid_owner_route' });
  assert.equal(calls, 1);
});

test('finite coverage deadline cancels stalled body without acknowledging or leaking response', async () => {
  let cancelled = 0;
  const c = client({ cursor: history, ioTimeoutMs: 20, fetch: async () =>
    new Response(new ReadableStream({ cancel() { cancelled++; } }), { headers: { 'content-type': 'application/json' } }) });
  await assert.rejects(c.compareCoverage(history, [live(1)]), { code: 'retry_exhausted' });
  assert.equal(cancelled, 1); assert.equal(c.cursor, history);
});
