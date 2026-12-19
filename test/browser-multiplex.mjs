import { binaryEvent, binaryHeaders } from './binary-wire.js';
// SDK composition fixture. It models owner metadata and Arrow wire frames;
// actual server authentication/storage is qualified by server.browser.mjs.
import assert from 'node:assert/strict';
import { createSecureServer } from 'node:http2';
import { createServer } from 'node:http';
import { readFileSync } from 'node:fs';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { tableFromArrays, tableFromIPC, tableToIPC } from 'apache-arrow';
import { serveExample } from '../examples/serve.mjs';
import { trustedBrowser } from './browser-trust.mjs';

const encode = rows => Buffer.from(tableToIPC(tableFromArrays({ value: Float64Array.from(rows) }), 'stream'));
const schema = Buffer.from(tableToIPC(tableFromArrays({ value: Float64Array.of(0) }).slice(0, 0), 'stream')).toString('base64');
const frame = binaryEvent;
async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
}
async function until(predicate) {
  const deadline = Date.now() + 5000;
  while (!predicate()) {
    assert.ok(Date.now() < deadline, 'fixture cleanup deadline');
    await delay(10);
  }
}

const identity = 'l1.'+'a'.repeat(32)+'.'+'1'.repeat(16)+'.'+'2'.repeat(16)+'.';
const marker = n => identity+'0.'+String(n).padStart(16,'0');
export async function multiplex(resources, t, name, engine, dir, pair) {
  const app = createServer(serveExample);
  const appOrigin = `http://127.0.0.1:${await listen(app)}`;
  resources.after(async () => { app.closeAllConnections(); await new Promise(resolve => app.close(resolve)); });
  const tokens = ['a', 'b', 'c'].map(value => value.repeat(64));
  const writeTokens = ['d', 'e', 'f'].map(value => value.repeat(64));
  const owners = [0, 0, 1], endpoints = [], live = new Map(), requests = [], admitted = [];
  const maximum = [0, 0], sockets = [new Set(), new Set()], connectionCounts = [0, 0];
  let staleRoute = false;
  const startup = [];
  for (const owner of [0, 1]) {
    const server = createSecureServer({ key: readFileSync(pair.key), cert: readFileSync(pair.cert) });
    server.on('session', session => {
      session.fixtureId = ++connectionCounts[owner];
      sockets[owner].add(session);
      session.on('error', () => {});
      session.on('close', () => sockets[owner].delete(session));
    });
    server.on('stream', (stream, headers) => {
      stream.on('error', () => {});
      const cors = {
        'access-control-allow-origin': appOrigin,
        'access-control-allow-methods': 'GET,POST,OPTIONS',
        'access-control-allow-headers': 'authorization,last-event-id,content-type,accept',
        'access-control-expose-headers': 'x-boilstream-stream-version',
      };
      const respond = (status, data, extra = {}) => {
        stream.respond({ ':status': status, ...cors, ...extra });
        if (data !== undefined) stream.end(data);
      };
      if (headers[':method'] === 'OPTIONS') { respond(204, ''); return; }
      const path = headers[':path'];
      const topic = path.startsWith('/ingest/')
        ? writeTokens.indexOf(path.slice('/ingest/'.length))
        : tokens.indexOf(headers.authorization?.slice('Bearer '.length));
      if (topic < 0) { respond(403, ''); return; }
      requests.push({ owner, topic, path: path.startsWith('/ingest/') ? '/ingest' : path,
        cursor: headers['last-event-id'], connection: stream.session.fixtureId, protocol: stream.session.alpnProtocol });
      if (path === '/fixture/bootstrap' && owner === 0 && topic === 0) {
        respond(200, JSON.stringify({ initialOwner: endpoints[0] }), { 'content-type': 'application/json' });
      } else if (path === '/stream/owner') {
        const route = topic === 1 && staleRoute ? 0 : owners[topic];
        if (topic === 1) staleRoute = false;
        respond(200, JSON.stringify({ protocol: 'boilstream-http-stream-route-v1', endpoint: endpoints[route] }),
          { 'content-type': 'application/json' });
      } else if (owners[topic] !== owner) {
        respond(421, JSON.stringify({ error: 'wrong_owner' }), { 'content-type': 'application/json' });
      } else if (path === '/stream/v3') {
        // A serialized client cannot pass this barrier. Both subscriptions
        // have to reach the owner before it sends either set of headers.
        if (owner === 0 && !headers['last-event-id']) {
          startup.push(admit);
          if (startup.length === 2) startup.forEach(open => open());
        } else admit();
        function admit() {
          respond(200, undefined, { ...binaryHeaders, 'x-boilstream-stream-version':'3' });
          live.set(topic, { stream, owner });
          maximum[owner] = Math.max(maximum[owner], [...live.values()].filter(value => value.owner === owner).length);
          stream.once('close', () => { if (live.get(topic)?.stream === stream) live.delete(topic); });
          stream.write(frame('live-ready', null, identity+'3.0000000000000000'));
          stream.write(frame('schema', schema));
          if (!headers['last-event-id']) stream.write(frame('batch', encode([topic]), marker(1)));
        }
      } else if (path === '/stream/snapshot') {
        respond(200, Buffer.concat([frame('schema', schema), frame('snapshot', encode([topic])),
          frame('snapshot-complete', null, 'r1.fixture')]), binaryHeaders);
      } else if (path.startsWith('/ingest/')) {
        const chunks = [];
        stream.on('data', chunk => chunks.push(chunk));
        stream.on('end', () => {
          const bytes = Buffer.concat(chunks), rows = [...tableFromIPC(bytes).getChild('value')];
          admitted.push({ topic, rows });
          const target = live.get(topic);
          if (!target) { respond(503, 'subscriber closed'); return; }
          target.stream.write(frame('batch', bytes.toString('base64'), marker(2)));
          respond(200, JSON.stringify({ rows: rows.length }), { 'content-type': 'application/json' });
        });
      } else respond(404, '');
    });
    endpoints.push(`https://127.0.0.1:${await listen(server)}`);
    resources.after(async () => {
      for (const session of sockets[owner]) session.destroy();
      await new Promise(resolve => server.close(resolve));
    });
  }
  const browser = await trustedBrowser(resources, name, engine, dir, pair);
  resources.after(() => browser.close());
  const page = await browser.newPage(), pageErrors = [];
  page.on('pageerror', error => pageErrors.push(error.message));
  await page.goto(appOrigin);
  await page.evaluate(async ({ endpoints, tokens }) => {
    const { BoilStreamSubscriptions, BoilStreamLiveConsumer } = await import('/src/index.js');
    const { initialOwner } = await fetch(endpoints[0] + '/fixture/bootstrap', {
      credentials: 'omit', redirect: 'error', headers: { authorization: 'Bearer ' + tokens[0] },
    }).then(response => response.json());
    const state = window.fixture = { rows: [[], [], []], starts: [0, 0, 0], consumers: [], origins: [], errors: [], discards: 0, refreshes: 0 };
    state.manager = new BoilStreamSubscriptions({
      subscription(topic) {
        const index = Number(topic);
        return { url: `${endpoints[0]}/stream/v3`, options: {
          getToken: () => tokens[index], ownerRouting: { allowedOrigins: endpoints, initialOwner: index < 2 ? initialOwner : undefined },
          mode: 'live',
          onLiveStart({ historyIncluded, ownerOrigin }) {
            state.origins[index] = ownerOrigin;
            if (historyIncluded) throw new Error('unexpected history');
            state.starts[index]++;
          },
          onRefreshRequired() { state.refreshes++; },
          async onBatch(table) { await Promise.resolve(); state.rows[index].push(...table.getChild('value')); },
          retryMinMs: 10, retryMaxMs: 20, maxRetries: 5, ioTimeoutMs: 10000,
        } };
      },
      createConsumer(url, options) { const consumer = new BoilStreamLiveConsumer(url, options); state.consumers.push(consumer); return consumer; },
      onError(topic, error) { state.errors.push({ topic, code: error.code }); },
    });
    state.manager.set({ principal: 'fixture', generation: 1, topics: ['0', '1', '2'] });
  }, { endpoints, tokens });
  await page.waitForFunction(() => window.fixture.errors.length || (window.fixture.consumers.length === 3 && window.fixture.consumers.every(c => c.cursor)), undefined, { timeout: 10000 });
  assert.deepEqual(await page.evaluate(() => window.fixture.errors), [], JSON.stringify(requests));
  assert.equal(live.size, 3);
  const initialConnections = [...connectionCounts];
  const post = async topic => {
    const ack = await page.evaluate(async ({ endpoint, bytes }) => {
      const response = await fetch(endpoint, { method: 'POST', credentials: 'omit', redirect: 'error',
        headers: { 'content-type': 'application/vnd.apache.arrow.stream' }, body: Uint8Array.from(bytes), signal: AbortSignal.timeout(5000) });
      if (!response.ok) throw new Error(`ingestion ${response.status}`);
      return response.json();
    }, { endpoint: `${endpoints[owners[topic]]}/ingest/${writeTokens[topic]}`, bytes: [...encode([10 + topic])] });
    assert.deepEqual(ack, { rows: 1 });
    await page.waitForFunction(({ topic, expected }) => window.fixture.consumers[topic].cursor === expected, { topic, expected: marker(2) });
  };
  const rows = await page.evaluate(async ({ endpoints, token }) => {
    const { BoilStreamSnapshotConsumer } = await import('/src/index.js');
    const values = [];
    const snapshot = new BoilStreamSnapshotConsumer(endpoints[0] + '/stream/snapshot', {
      ownerRouting: { allowedOrigins: endpoints, initialOwner: window.fixture.origins[0] },
      getToken: () => token, maxRetries: 0,
      onSnapshotStart() {}, onSnapshotDiscard() {}, onRefreshRequired() {}, onSnapshotComplete() {},
      onSnapshot(table) { values.push(...table.getChild('value')); },
    });
    await snapshot.run();
    return values;
  }, { endpoints, token: tokens[0] });
  assert.deepEqual(rows, [0]);
  assert.equal(live.size, 3);
  await post(0);
  const local = requests.filter(r => r.topic < 2);
  assert.deepEqual(local.map(r => r.path), ['/fixture/bootstrap', '/stream/v3', '/stream/v3', '/stream/snapshot', '/ingest']);
  assert.equal(new Set(local.slice(0, 4).map(r => r.connection)).size, 1, 'warm owner must multiplex live and snapshot');
  // Linux WebKit can choose a fresh TLS session for non-idempotent POSTs.
  // Fetch cannot select a socket. Verify one ACK and one live echo everywhere.
  if (name !== 'webkit') assert.equal(local[4].connection, local[0].connection);
  t.diagnostic(name + ' warm owner socket IDs (bootstrap, two V3, snapshot, write) ' + local.map(r => r.connection).join('/'));
  assert.equal(requests.filter(r => r.topic === 2 && r.path === '/stream/owner').length, 1);
  await page.evaluate(() => window.fixture.manager.set({ principal: 'fixture', generation: 1, topics: ['1', '2'] }));
  await until(() => !live.has(0));
  assert.equal(live.size, 2);
  owners[1] = 1; staleRoute = true;
  live.get(1).stream.end();
  await until(() => live.get(1)?.owner === 1);
  await post(1);
  await post(2);
  const result = await page.evaluate(async () => {
    const state = window.fixture;
    await state.manager.close();
    return { rows: state.rows, starts: state.starts, errors: state.errors, discards: state.discards,
      refreshes: state.refreshes, cursors: state.consumers.map(c => c.cursor) };
  });
  await until(() => live.size === 0);
  assert.deepEqual(result, { rows: [[0, 10], [1, 11], [2, 12]], starts: [1, 2, 1], errors: [], discards: 0,
    refreshes: 0, cursors: [marker(2), marker(2), marker(2)] });
  assert.deepEqual(pageErrors, []);
  assert.deepEqual(admitted, [0, 1, 2].map(topic => ({ topic, rows: [10 + topic] })));
  assert.deepEqual(maximum, [2, 2]);
  assert.ok(requests.every(request => request.protocol === 'h2'));
  const resumed = requests.filter(request => request.topic === 1 && request.path === '/stream/v3' && request.cursor);
  assert.ok(resumed.some(request => request.owner === 0), 'stale owner was refused');
  assert.ok(resumed.some(request => request.owner === 1), 'new owner received new subscription');
  assert.ok(resumed.every(request => request.cursor === marker(1)), 'owner recovery preserved applied cursor');
  const mixedConnections = [0, 1].map(owner => {
    const matching = requests.filter(request => request.owner === owner);
    const streams = new Set(matching.filter(request => request.path === '/stream/v3').map(request => request.connection));
    return new Set(matching.filter(request => request.path === '/ingest' && streams.has(request.connection)).map(request => request.connection)).size;
  });
  t.diagnostic(`${name}: initial owner sockets ${initialConnections.join('/')}, cumulative after recovery ${connectionCounts.join('/')}, sockets sharing SSE/POST ${mixedConnections.join('/')}; all requests H2`);
}
