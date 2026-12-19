// Local HTTP browser qualification of the installed SDK/decoder. This is not
// qualification of a deployed BoilStream server, TLS proxy or authorization.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:http';
import { readFileSync } from 'node:fs';
import { once } from 'node:events';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { chromium, firefox, webkit } from 'playwright';
import { binaryEvent, binaryHeaders } from './binary-wire.js';
import { tableFromArrays, tableToIPC } from 'apache-arrow';

// An independent Arrow implementation creates the wire; browser flechette
// decodes nullable duplicates, Unicode and int64 values beyond JS safe integers.
const sample = tableFromArrays({
  value: [11, null, 11],
  label: ['雪\n🌊', null, '雪\n🌊'],
  exact: BigInt64Array.from([9007199254740993n, -9007199254740993n, 0n]),
});
const ipc = Buffer.from(tableToIPC(sample, 'stream')).toString('base64');
import { start, marker, liveHeaders, frame, terminal } from './live-wire.js';
const initial = start(Buffer.from(tableToIPC(sample.slice(0, 0), 'stream')).toString('base64'));
const files = new Map([
  ['/src/index.js', new URL('../src/index.js', import.meta.url)],
  ['/src/decoder.js', new URL('../src/decoder.js', import.meta.url)],
  ...['snapshot-consumer','binary-frame','stream-routing','handover','recovery','subscriptions', 'live-history'].map(name => [`/src/${name}.js`,new URL(`../src/${name}.js`,import.meta.url)]),
  ...['index', 'parse', 'errors'].map(name => [`/parser/${name}.js`, new URL(`../node_modules/eventsource-parser/dist/${name}.js`, import.meta.url)]),
  ['/flechette.mjs', new URL('../node_modules/@uwdata/flechette/dist/flechette.mjs', import.meta.url)],
]);

for (const [name, engine] of Object.entries({ chromium, firefox, webkit })) {
  test(`${name}: V3 reconnect carries the applied marker and decodes independent Arrow`, { timeout: 30000 }, async t => {
    const headers = [];
    const server = createServer((req, res) => {
      if (req.url === '/stream/v3') {
        headers.push(req.headers['last-event-id']);
        assert.equal(req.headers.authorization, 'Bearer ' + 'a'.repeat(64));
        res.writeHead(200, liveHeaders);
        const wire = initial + frame('batch', ipc, marker(headers.length))
          + (headers.length === 1 ? '' : terminal + frame('batch', ipc, marker(3)));
        void (async () => {
          for (let i = 0; i < wire.length; i += 31) { res.write(wire.slice(i, i + 31)); await nextTurn(); }
          res.end();
        })();
      } else if (files.has(req.url)) {
        res.writeHead(200, { 'content-type': 'text/javascript' });
        res.end(readFileSync(files.get(req.url)));
      } else {
        res.writeHead(200, { 'content-type': 'text/html' });
        res.end('<script type="importmap">{"imports":{"@uwdata/flechette":"/flechette.mjs","eventsource-parser":"/parser/index.js"}}</script>');
      }
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(async () => {
      server.closeAllConnections();
      await new Promise(resolve => server.close(resolve));
    });
    const browser = await engine.launch();
    t.after(() => browser.close());
    const page = await browser.newPage();
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.goto(`http://127.0.0.1:${server.address().port}`);
    const result = await page.evaluate(async () => {
      const { BoilStreamLiveConsumer } = await import('/src/index.js');
      const rows = [], cursors = [];
      let refreshed = 0;
      const consumer = new BoilStreamLiveConsumer(location.origin + '/stream/v3', {
        format: 'sse', getToken: () => 'a'.repeat(64), onLiveStart() {},
        onBatch(table, cursor) {
          rows.push({ value: [...table.getChild('value')], label: [...table.getChild('label')],
            exact: [...table.getChild('exact')].map(String) });
          cursors.push(cursor);
        },
        onRefreshRequired() { refreshed++; },
      });
      try { await consumer.run(); }
      catch (error) { if (error.code !== 'refresh_required') throw error; }
      return { rows, cursors, refreshed };
    });
    assert.equal(result.refreshed, 1);
    assert.deepEqual(errors, []);
    assert.deepEqual(headers, [undefined, marker(1)]);
    assert.deepEqual(result.cursors, [marker(1), marker(2)]);
    const row = { value: [11, null, 11], label: ['雪\n🌊', null, '雪\n🌊'], exact: ['9007199254740993', '-9007199254740993', '0'] };
    assert.deepEqual(result.rows, [row, row]);
    console.log(`${name} ${browser.version()}`);
  });
}

for (const [name, engine] of Object.entries({ chromium, firefox, webkit })) {
  for (const format of ['binary', 'sse']) test(`${name}: ${format} finite snapshot CORS, header renewal and interrupted snapshot replacement`, { timeout: 30000 }, async t => {
    const app = createServer((req, res) => {
      if (files.has(req.url)) {
        res.writeHead(200, { 'content-type': 'text/javascript' });
        res.end(readFileSync(files.get(req.url)));
      } else {
        res.writeHead(200, { 'content-type': 'text/html' });
        res.end('<script type="importmap">{"imports":{"@uwdata/flechette":"/flechette.mjs","eventsource-parser":"/parser/index.js"}}</script>');
      }
    });
    app.listen(0, '127.0.0.1'); await once(app, 'listening');
    const appOrigin = `http://127.0.0.1:${app.address().port}`;
    const requests = [], preflights = [];
    const empty = Buffer.from(tableToIPC(tableFromArrays({ value: [11, null, 11] }).slice(0, 0), 'stream')).toString('base64');
    const rows = Buffer.from(tableToIPC(tableFromArrays({ value: [11, null, 11] }), 'stream')).toString('base64');
    const endpoint = createServer((req, res) => {
      res.setHeader('access-control-allow-origin', appOrigin);
      res.setHeader('access-control-expose-headers', 'x-boilstream-sse-version,x-boilstream-stream-version');
      if (req.method === 'OPTIONS') {
        preflights.push(req.headers['access-control-request-headers']);
        res.writeHead(204, { 'access-control-allow-methods': 'GET', 'access-control-allow-headers': 'authorization,last-event-id' });
        res.end(); return;
      }
      requests.push({ path: req.url, authorization: req.headers.authorization, cursor: req.headers['last-event-id'], origin: req.headers.origin });
      if (requests.length === 1) { res.writeHead(401); res.end(); return; }
      assert.equal(req.headers.accept, format === 'binary' ? binaryHeaders['content-type'] : 'text/event-stream');
      res.writeHead(200, format === 'binary' ? binaryHeaders : { 'content-type': 'text/event-stream', 'x-boilstream-sse-version': '1' });
      const event = format === 'binary' ? binaryEvent : frame;
      const parts = [event('schema', empty), event('snapshot', rows)];
      if (requests.length !== 2) parts.push(event('snapshot-complete', '{}', 'r1.base'));
      res.end(format === 'binary' ? Buffer.concat(parts) : parts.join(''));
    });
    endpoint.listen(0, '127.0.0.1'); await once(endpoint, 'listening');
    t.after(async () => {
      for (const server of [app, endpoint]) { server.closeAllConnections(); await new Promise(resolve => server.close(resolve)); }
    });
    const browser = await engine.launch(); t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(appOrigin);
    const result = await page.evaluate(async ({url, format}) => {
      const { BoilStreamSnapshotConsumer } = await import('/src/index.js');
      const active = [], renewals = []; let staged = [], starts = 0, discards = 0, renewed = false;
      const c = new BoilStreamSnapshotConsumer(url, {
        format,
        getToken: ({ unauthorized }) => { renewals.push(unauthorized); renewed ||= unauthorized; return (renewed ? 'b' : 'a').repeat(64); },
        onSnapshotStart: () => { starts++; staged = []; },
        onSnapshot: async table => { await Promise.resolve(); staged.push(...table.getChild('value')); },
        onSnapshotComplete: async () => { await Promise.resolve(); active.push(...staged); },
        onSnapshotDiscard: () => { discards++; staged = []; },
        onRefreshRequired: () => {},
        retryMinMs: 1, retryMaxMs: 2, maxRetries: 3,
      });
      try { await c.run(); } catch (error) { return { error: error.code }; }
      return { active, starts, discards, cursor: c.cursor, renewals };
    }, {url: `http://127.0.0.1:${endpoint.address().port}/stream/snapshot`, format});
    assert.equal(result.error, undefined, JSON.stringify({ result, preflights, requests: requests.length }));
    assert.deepEqual(result, { active: [11, null, 11], starts: 2, discards: 1, cursor: 'r1.base', renewals: [false, true, false] });
    assert.ok(preflights.length >= 1 && preflights.every(value => value.includes('authorization')));
    assert.deepEqual(requests.map(request => request.authorization), [`Bearer ${'a'.repeat(64)}`, `Bearer ${'b'.repeat(64)}`, `Bearer ${'b'.repeat(64)}`]);
    assert.ok(requests.every(request => request.path === '/stream/snapshot' && request.cursor === undefined && request.origin === appOrigin));
  });
}
