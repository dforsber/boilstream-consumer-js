// Actual SDK -> verified TLS/H2 BoilStream; proxy is used only for fault injection.
// Invoked by the server's test-sse-browser target; stdin carries private fixture
// credentials, stdout is bounded fixture control. Never fabricate SSE frames.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { connect } from 'node:http2';
import { once } from 'node:events';
import { readFileSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { trustedBrowser } from './browser-trust.mjs';
import { createInterface } from 'node:readline';
import { chromium, firefox, webkit } from 'playwright';

const lines = createInterface({ input: process.stdin });
const input = lines[Symbol.asyncIterator]();
const config = JSON.parse((await input.next()).value);
assert.equal(new URL(config.endpoint).hostname, 'localhost');
assert.equal(new URL(config.endpoint).protocol, 'https:');
assert.notEqual(process.env.NODE_TLS_REJECT_UNAUTHORIZED, '0', 'TLS verification must remain enabled');
async function command(command, value) {
  process.stdout.write(JSON.stringify({ command, value, suite: config.suite ?? 'snapshot' }) + '\n');
  const reply = await input.next();
  assert.ok(!reply.done && JSON.parse(reply.value).ok, 'native fixture command failed');
}
const ca = readFileSync(config.ca);
const direct = ['direct', 'live'].includes(config.suite);
const cleanup = [];
const resources = { after: remove => cleanup.push(remove) };
const version = browser => (browser.browser?.() ?? browser).version();
const files = new Map([
  ...['index', 'consumer', 'decoder', 'snapshot-consumer', 'binary-frame', 'stream-routing','handover','recovery', 'subscriptions', 'live-history'].map(name => [`/src/${name}.js`, new URL(`../src/${name}.js`, import.meta.url)]),
  ...['index', 'parse', 'errors'].map(name => [`/parser/${name}.js`, new URL(`../node_modules/eventsource-parser/dist/${name}.js`, import.meta.url)]),
  ['/flechette.mjs', new URL('../node_modules/@uwdata/flechette/dist/flechette.mjs', import.meta.url)],
]);
const app = createServer((req, res) => {
  if (files.has(req.url)) {
    res.writeHead(200, { 'content-type': 'text/javascript' });
    res.end(readFileSync(files.get(req.url)));
  } else if (req.url === '/') {
    res.writeHead(200, { 'content-type': 'text/html', 'cache-control': 'no-store' });
    res.end('<script type="importmap">{"imports":{"@uwdata/flechette":"/flechette.mjs","eventsource-parser":"/parser/index.js"}}</script>');
  } else { res.writeHead(404); res.end(); }
});
let upstream, browser, interruptSnapshot = false, interrupted = 0, fault = "none";
const setFault = value => {
  assert.ok(["none", "disconnect-schema", "disconnect-schema-always", "stall-body"].includes(value));
  fault = value;
};
const requests = [], preflights = [], responses = [], sessions = new Set();
// Leave time for child/native cleanup inside the server fixture's 45-second bound.
const deadline = setTimeout(() => { void browser?.close(); upstream?.destroy(); }, 25000);
const proxy = createServer((req, res) => {
  if (!['/stream/snapshot', '/stream/v3'].includes(req.url) || !['GET', 'OPTIONS'].includes(req.method)) { res.writeHead(404); res.end(); return; }
  const headers = { ':method': req.method, ':path': req.url };
  for (const name of ['origin', 'authorization', 'last-event-id', 'accept', 'access-control-request-method', 'access-control-request-headers']) {
    if (req.headers[name] !== undefined) headers[name] = req.headers[name];
  }
  if (req.method === 'GET') requests.push({ cursor: headers['last-event-id'], credential: headers.authorization === `Bearer ${config.good}` ? 'good' : 'bad', origin: headers.origin });
  else preflights.push(headers['access-control-request-headers']);
  const stream = upstream.request(headers);
  sessions.add(stream);
  stream.on('close', () => sessions.delete(stream));
  stream.on('error', () => { if (!res.headersSent) res.writeHead(502); res.end(); });
  res.on('close', () => stream.close());
  stream.on('response', response => {
    const { ':status': status, ...headers } = response;
    responses.push({ method: req.method, status, origin: headers['access-control-allow-origin'], allowed: headers['access-control-allow-headers'] });
    res.writeHead(status, headers);
    res.flushHeaders();
    const cutKind = interruptSnapshot ? 'snapshot' : fault.startsWith('disconnect-schema') ? 'schema' : undefined;
    if (req.method === 'GET' && status === 200 && cutKind) {
      interruptSnapshot = false;
      if (fault === 'disconnect-schema') fault = 'none';
      let pending = Buffer.alloc(0), cut = false;
      stream.on('data', chunk => {
        if (cut) return;
        pending = Buffer.concat([pending, chunk]);
        if (pending.length > 1024 * 1024) { res.destroy(new Error('fixture frame limit')); stream.close(); return; }
        // Preserve exact server bytes, cutting only after a complete binary
        // frame. This proxy injects transport failure; it never creates data.
        while (pending.length >= 16) {
          assert.equal(pending.subarray(0,4).toString(), 'BSF1');
          const padded = size => (size + 7) & ~7;
          const length = 16 + padded(pending.readUInt16BE(6)) + padded(pending.readUInt32BE(8));
          assert.ok(length <= 1024 * 1024, 'fixture frame limit');
          if (pending.length < length) break;
          const frame = pending.subarray(0, length);
          pending = pending.subarray(length);
          res.write(frame);
          if (frame[4] === (cutKind === 'snapshot' ? 2 : 1)) {
            cut = true; interrupted++; res.end(); stream.close(); return;
          }
        }
      });
      stream.on('end', () => { if (!cut) { res.write(pending); res.end(); } });
    } else if (req.method === 'GET' && status === 200 && fault === 'stall-body') {
      stream.pause(); // Model a proxy that sends headers but never flushes its SSE body.
    } else stream.pipe(res); // Ordinary proxy path preserves transport backpressure.
  });
  stream.end();
});
async function listen(server, port = 0) { server.listen(port, '127.0.0.1'); await once(server, 'listening'); return `http://127.0.0.1:${server.address().port}`; }
async function shutdown(server) { server.closeAllConnections(); await new Promise(resolve => server.close(resolve)); }
try {
  // Negative control: the self-signed fixture chain must fail without its CA.
  await new Promise((resolve, reject) => {
    const untrusted = connect(config.endpoint, { ca: [] });
    const timer = setTimeout(() => { untrusted.destroy(); reject(new Error('TLS negative control timed out')); }, 5000);
    untrusted.once('connect', () => { clearTimeout(timer); untrusted.destroy(); reject(new Error('untrusted TLS accepted')); });
    untrusted.once('error', error => { clearTimeout(timer); untrusted.destroy();
      if (['UNABLE_TO_VERIFY_LEAF_SIGNATURE', 'UNABLE_TO_GET_ISSUER_CERT_LOCALLY', 'SELF_SIGNED_CERT_IN_CHAIN', 'DEPTH_ZERO_SELF_SIGNED_CERT'].includes(error.code)) resolve(); else reject(error); });
  });
  upstream = connect(config.endpoint, { ca, rejectUnauthorized: true });
  await once(upstream, 'connect');
  assert.equal(upstream.socket.authorized, true);
  upstream.on('error', () => {}); // Individual streams surface failures to the SDK.
  const origin = await listen(app, config.appPort);
  const proxyEndpoint = (await listen(proxy)) + '/stream/snapshot';
  const endpoint = config.suite === 'live' ? config.endpoint.replace('/stream/snapshot', '/stream/v3') : direct ? config.endpoint : proxyEndpoint;
  const expected = [null, '11', '11', '9007199254740993'];
  let checks = 0;
  assert.ok(['chromium', 'firefox', 'webkit'].includes(config.browser));
  assert.ok(['snapshot', 'recovery', 'direct', 'live'].includes(config.suite ?? 'snapshot'));
  for (const [name, engine] of Object.entries({ chromium, firefox, webkit }).filter(([name]) => name === config.browser)) {
    if (direct) {
      const dir = mkdtempSync(join(tmpdir(), 'boilstream-native-browser-'));
      resources.after(() => rmSync(dir, { recursive: true, force: true }));
      browser = await trustedBrowser(resources, name, engine, dir, config);
    } else browser = await engine.launch();
    const page = await browser.newPage();
    const errors = [], observations = [];
    if (direct) page.on('request', request => {
      if (![endpoint, endpoint.replace('/stream/snapshot', '/stream/v3')].includes(request.url()) || request.method() !== 'GET') return;
      observations.push(request.allHeaders().then(headers => requests.push({
        cursor: headers['last-event-id'],
        credential: headers.authorization === `Bearer ${config.good}` ? 'good' : 'bad',
        origin: headers.origin,
      })));
    });
    page.on('pageerror', error => errors.push(error.message));
    const value = 23;
    await page.exposeFunction('appendNative', () => command('append', value));
    await page.goto(origin);
    if (config.suite === 'live') {
      const { immediateLive } = await import('./server.live.mjs');
      checks = await immediateLive(page, endpoint, config.bad, config.good, expected);
      await Promise.all(observations);
      assert.deepEqual(errors, []);
      assert.deepEqual(requests.map(request => request.credential), ['bad', 'good', 'good', 'good']);
      assert.ok(requests.every(request => request.origin === origin));
      process.stderr.write(`${name} ${version(browser)}: immediate binary live, new tail, restart refusal, separate history PASS\n`);
      await browser.close(); browser = undefined;
      continue;
    }
    if (config.suite === 'recovery') {
      const { recovery } = await import('./server.recovery.mjs');
      checks = await recovery(page, endpoint, config.good, requests, setFault);
      assert.deepEqual(errors, []);
      process.stderr.write(`${name} ${version(browser)}: disconnect recovery, retry exhaustion, stalled proxy, disposal PASS\n`);
      await browser.close(); browser = undefined;
      continue;
    }
    interruptSnapshot = !direct;
    const requestStart = requests.length;
    const result = await page.evaluate(async ({ endpoint, bad, good }) => {
      const { BoilStreamSnapshotConsumer, BoilStreamLiveConsumer, createLiveHistoryCoverage } = await import('/src/index.js');
      const rows = table => [...table.getChild('v')].map(value => value === null ? null : String(value));
      let staged = [], active = [], starts = 0, discards = 0, refreshed = 0, renewed = false;
      const renewals = [];
      const defaults = {
        getToken: () => good, onSnapshotStart() {}, onSnapshot() {}, onSnapshotComplete() {},
        onSnapshotDiscard() {}, onBatch() {}, onRefreshRequired() { refreshed++; },
        retryMinMs: 5, retryMaxMs: 20, maxRetries: 3, ioTimeoutMs: 10000,
      };
      const snapshot = new BoilStreamSnapshotConsumer(endpoint, { ...defaults,
        getToken: ({ unauthorized }) => { renewals.push(unauthorized); renewed ||= unauthorized; return renewed ? good : bad; },
        onSnapshotStart() { starts++; staged = []; },
        async onSnapshot(table) { await Promise.resolve(); staged.push(...rows(table)); },
        async onSnapshotComplete() { await Promise.resolve(); active = [...staged]; snapshot.close(); },
        onSnapshotDiscard() { discards++; staged = []; },
      });
      await snapshot.run();
      const cut = snapshot.cursor;
      let liveRows = [], cursorDuringCommit;
      const live = new BoilStreamLiveConsumer(endpoint.replace('/stream/snapshot', '/stream/v3'), {
        ...defaults, onLiveStart: () => window.appendNative(),
        async onBatch(table) {
          cursorDuringCommit = live.cursor;
          await Promise.resolve();
          liveRows.push(...rows(table));
          live.close();
        },
      });
      await live.run();
      let applicationError, rejectedRows = [], failures = 0;
      const rejected = new BoilStreamSnapshotConsumer(endpoint, { ...defaults,
        onSnapshot(table) { rejectedRows.push(...rows(table)); },
        async onSnapshotComplete() { await Promise.resolve(); throw new Error('fixture application failure'); },
        onRefreshRequired() { failures++; },
      });
      try { await rejected.run(); } catch (error) { applicationError = error.code; }
      let replayRows = [], covered;
      const recovery = new BoilStreamSnapshotConsumer(endpoint, { ...defaults,
        onSnapshot(table) { replayRows.push(...rows(table)); },
        onSnapshotComplete(receipt, context) {
          covered = createLiveHistoryCoverage(receipt, context.liveIdentity)(live.cursor);
        },
      });
      await recovery.run();
      return { active, starts, discards, renewals, refreshed, cut, liveRows, liveCursor: live.cursor, cursorDuringCommit,
        applicationError, rejectedRows, rejectedCursor: rejected.cursor, failures, replayRows, receipt: recovery.cursor, covered };
    }, { endpoint, bad: config.bad, good: config.good });
    await Promise.all(observations);
    assert.deepEqual(errors, []);
    assert.deepEqual(result.active.slice().sort(), expected.slice().sort());
    assert.equal(result.starts, direct ? 1 : 2); assert.equal(result.discards, direct ? 0 : 1);
    assert.deepEqual(result.renewals, direct ? [false, true] : [false, true, false]);
    assert.equal(result.refreshed, 0); assert.match(result.cut, /^r1\./);
    assert.deepEqual(result.liveRows, [String(value)]);
    assert.equal(result.cursorDuringCommit, undefined);
    assert.match(result.liveCursor, /^l1\./);
    assert.equal(result.applicationError, 'application_failed');
    const committed = [...expected, String(value)].sort();
    assert.deepEqual(result.rejectedRows.sort(), committed);
    assert.equal(result.rejectedCursor, undefined); assert.equal(result.failures, 1);
    assert.deepEqual(result.replayRows.sort(), committed);
    assert.notEqual(result.receipt, result.cut); assert.equal(result.covered, true);
    const seen = requests.slice(requestStart);
    assert.deepEqual(seen.map(request => request.credential), direct ? ['bad', 'good', 'good', 'good', 'good'] : ['bad', 'good', 'good', 'good', 'good', 'good']);
    assert.ok(seen.every(request => request.cursor === undefined));
    assert.ok(seen.every(request => request.origin === origin));
    // Browsers may cache every header permitted by the first response (WebKit),
    // or preflight again when Last-Event-ID is first used (Chromium/Firefox).
    if (!direct) {
      assert.ok(preflights.length > 0 && preflights.every(headers => headers.includes('authorization')));
      assert.ok(responses.filter(response => response.method === 'OPTIONS').every(response =>
        response.status === 204 && response.origin === origin &&
        response.allowed.split(',').map(value => value.trim()).includes('last-event-id')));
    }
    checks += 4; expected.push(String(value));
    process.stderr.write(`${name} ${version(browser)}: snapshot restart/renewal, live delivery, app failure, finite recovery PASS\n`);
    await browser.close(); browser = undefined;
  }
  assert.equal(interrupted, direct ? 0 : config.suite === 'recovery' ? 4 : 1);
  assert.equal(checks, 4);
  await command('complete', checks);
} catch (error) {
  process.stderr.write(JSON.stringify({ requests, preflights, responses, interrupted }) + '\n');
  throw error;
} finally {
  clearTimeout(deadline);
  // Always remove fixture trust, even if closing a browser or server fails.
  const failures = [];
  const removals = [
    async () => { if (browser) await browser.close(); },
    () => { for (const stream of sessions) stream.close(); upstream?.destroy(); },
    () => shutdown(proxy), () => shutdown(app),
    () => { lines.close(); process.stdin.destroy(); },
    ...cleanup.reverse(),
  ];
  for (const remove of removals) try { await remove(); } catch (error) { failures.push(error); }
  if (failures.length) throw new AggregateError(failures, 'browser fixture cleanup failed');
}
