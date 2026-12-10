import { test } from 'node:test';
import assert from 'node:assert/strict';
import { tableFromIPC } from 'apache-arrow';
import { encodeIntake, capacityRefusal, runIntakeWorker } from './intake-workload.mjs';

const origin = 'https://owner.test', seed = 'https://seed.test';
const route = endpoint => new Response(JSON.stringify({ protocol: 'boilstream-http-ingest-route-v1', endpoint }));
const accepted = rows => new Response(JSON.stringify({ status: 'success', rows }));
const refusal = (status = 503, resource = 'setup', change = {}) => new Response(JSON.stringify({
  error: 'busy', code: 'ingestion_capacity', resource, accepted: false, retry_after_ms: 100, ...change,
}), { status, headers: { 'content-type': 'application/json', 'retry-after': '1', 'x-retry-after-ms': '100' } });
const base = { origin: seed, allowedOrigins: [seed, origin], token: 'private-token', worker: 2, batches: 2, size: 5, deadline: 10000 };

test('standard Arrow encoder preserves exact identities, BIGINT types and nullability', () => {
  for (const [worker, batch, size] of [[0, 0, 1], [71, 31, 4096]]) {
    const table = tableFromIPC(encodeIntake(worker, batch, size));
    assert.deepEqual(table.schema.fields.map(f => [f.name, String(f.type), f.nullable]),
      ['worker', 'sequence', 'value'].map(name => [name, 'Int64', true]));
    assert.equal(table.numRows, size);
    for (let i = 0; i < size; i++) {
      const row = table.get(i), sequence = BigInt(batch * size + i);
      assert.deepEqual([row.worker, row.sequence, row.value], [BigInt(worker), sequence, BigInt(worker) * 1000000n + sequence]);
    }
  }
  for (const args of [[-1, 0, 1], [72, 0, 1], [0, 32, 1], [0, 0, 0], [0, 0, 4097], [true, 0, 1]])
    assert.throws(() => encodeIntake(...args));
});

test('only the entire capacity contract proves non-admission', async () => {
  for (const [status, resource, expected] of [[429, 'memory', true], [429, 'queue', true], [503, 'setup', true], [429, 'setup', false], [500, 'setup', false]]) {
    const response = refusal(status, resource);
    assert.equal(capacityRefusal(response, await response.json()), expected);
  }
  for (const change of [{ accepted: true }, { retry_after_ms: true }, { retry_after_ms: 101 }, { extra: 1 }, { code: 'other' }, { resource: 'other' }]) {
    const response = refusal(503, 'setup', change);
    assert.equal(capacityRefusal(response, await response.json()), false);
  }
  const response = refusal(); response.headers.set('retry-after', '1, 1');
  assert.equal(capacityRefusal(response, await response.json()), false);
});

test('worker discovers first and retries only a complete refusal with the same retained body', async () => {
  let time = 0; const calls = [];
  const replies = [route(origin), refusal(429, 'queue'), accepted(5), accepted(5)];
  const outcomes = await runIntakeWorker({ ...base, now: () => time, sleep: async ms => { time += ms; },
    fetch: async (url, init) => { calls.push({ url, ...init }); return replies.shift(); } });
  assert.deepEqual(outcomes.map(o => o.outcome), ['refused', 'accepted', 'accepted']);
  assert.deepEqual(calls.map(c => c.method ?? 'GET'), ['GET', 'POST', 'POST', 'POST']);
  assert.equal(calls[0].url, seed + '/ingest/private-token');
  assert.ok(calls.slice(1).every(c => c.url === origin + '/ingest/private-token'));
  assert.equal(calls[1].body, calls[2].body, 'refusal must not re-encode or copy the Arrow batch');
  assert.notEqual(calls[2].body, calls[3].body);
  assert.equal(time, 100);
  assert.equal(outcomes[0].refusal_resource, 'queue');
  assert.ok(!JSON.stringify(outcomes).includes('private-token'));
});

test('discovery rejects untrusted routes before encoding or dispatching a body', async () => {
  for (const endpoint of ['https://outside.test', 'http://owner.test', origin + '/path', 'https://user@owner.test']) {
    const calls = [];
    const outcomes = await runIntakeWorker({ ...base, now: () => 0, fetch: async (...args) => { calls.push(args); return route(endpoint); } });
    assert.deepEqual(outcomes.map(o => o.outcome), ['not-dispatched']);
    assert.equal(calls.length, 1); assert.equal(calls[0][1]?.body, undefined);
    assert.equal(outcomes[0].attempted_rows, 0);
  }
});

test('unknown, denied, truncated and lost acknowledgements never replay a write', async () => {
  for (const response of [new Response('{}', { status: 429 }), new Response('{}', { status: 403 }),
    new Response(JSON.stringify({ error: 'Producer session closed; reconnect to admit a new session' }), { status: 409 }),
    new Response(JSON.stringify({ error: 'Ingestion session authority changed' }), { status: 500 }),
    refusal(409, 'setup'), refusal(500, 'setup'),
    new Response('{', { status: 503 }), accepted(4), new Error('lost acknowledgement private-token')]) {
    let posts = 0;
    const outcomes = await runIntakeWorker({ ...base, now: () => 0, fetch: async (_url, init) => {
      if (!init?.method) return route(origin);
      posts++; if (response instanceof Error) throw response; return response;
    } });
    assert.equal(posts, 1); assert.deepEqual(outcomes.map(o => o.outcome), ['uncertain']);
    assert.equal(outcomes[0].accepted_rows, 0); assert.equal(outcomes[0].attempted_rows, 5);
    assert.ok(!JSON.stringify(outcomes).includes('private-token'));
  }
});

test('one absolute deadline bounds discovery and capacity retries without late dispatch', async () => {
  for (const metadata of [false, true]) {
    let time = 0, calls = 0, posts = 0;
    const outcomes = await runIntakeWorker({ ...base, deadline: 150, now: () => time, sleep: async ms => { time += ms; },
      fetch: async (_url, init) => { calls++; if (!init?.method) return metadata ? refusal() : route(origin); posts++; return refusal(); } });
    assert.equal(time, 150);
    assert.equal(posts, metadata ? 0 : 2);
    assert.equal(calls, metadata ? 1 : 3);
    assert.deepEqual(outcomes.map(o => o.outcome), metadata ? ['discovery-refused'] : ['refused', 'refused']);
  }
  let calls = 0;
  assert.deepEqual(await runIntakeWorker({ ...base, now: () => 10000, fetch: async () => { calls++; } }), []);
  assert.equal(calls, 0);
});

test('invalid UTF8 and oversized replies cancel unread bytes and never replay', async () => {
  for (const bytes of [new Uint8Array([0xff]), new Uint8Array(16385)]) {
    let cancelled = 0, posts = 0;
    const body = new ReadableStream({ start(controller) { controller.enqueue(bytes); }, cancel() { cancelled++; } });
    const outcomes = await runIntakeWorker({ ...base, now: () => 0, fetch: async (_url, init) => {
      if (!init?.method) return route(origin);
      posts++; return new Response(body, { status: 503 });
    } });
    assert.equal(posts, 1); assert.equal(cancelled, 1); assert.equal(body.locked, false);
    assert.deepEqual(outcomes.map(o => o.outcome), ['uncertain']);
  }
});


test('setup refusal permits fresh admission but denial or an uncertain result stops further writes', async () => {
  for (const terminal of [new Response('{}', { status: 403 }), new Response('{}', { status: 401 }),
    new Error('connection lost after possible publication')]) {
    let time = 0;
    const bodies = [];
    const outcomes = await runIntakeWorker({ ...base, now: () => time, sleep: async ms => { time += ms; },
      fetch: async (_url, init) => {
        if (!init?.method) return route(origin);
        bodies.push(init.body);
        if (bodies.length === 1) return refusal();
        if (bodies.length > 2) throw new Error('unexpected replay after terminal outcome');
        if (terminal instanceof Error) throw terminal;
        return terminal;
      } });
    assert.deepEqual(outcomes.map(o => o.outcome), ['refused', 'uncertain']);
    assert.equal(bodies.length, 2);
    assert.equal(bodies[0], bodies[1], 'certified retry copied or re-encoded the retained request');
    assert.equal(outcomes[0].refusal_resource, 'setup');
    assert.equal(outcomes[1].accepted_rows, 0);
    assert.equal(time, 100);
  }
});
