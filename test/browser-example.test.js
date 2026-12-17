import { binaryEvent, binaryHeaders } from './binary-wire.js';
// Drive the shipped page and its real SDK, with an independent Arrow wire encoder.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { chromium, firefox, webkit } from 'playwright';
import { tableFromArrays, tableToIPC } from 'apache-arrow';
import { serveExample } from '../examples/serve.mjs';

const token = 'a'.repeat(64);
const encode = values => Buffer.from(tableToIPC(tableFromArrays({ value: values }), 'stream')).toString('base64');
const schema = Buffer.from(tableToIPC(tableFromArrays({ value: [11, null, 11] }).slice(0, 0), 'stream')).toString('base64');
const identity = 'l1.'+'a'.repeat(32)+'.'+'1'.repeat(16)+'.'+'2'.repeat(16)+'.';
const frame = binaryEvent;
for (const [name, engine] of Object.entries({ chromium, firefox, webkit })) {
  test(`${name}: shipped demo stages, commits, watches live, refreshes and fails closed`, { timeout: 30000 }, async t => {
    const requests = [], closed = [], closing = []; let current;
    const server = createServer((req, res) => {
      if (!['/stream/snapshot','/stream/v3'].includes(req.url)) return serveExample(req, res);
      requests.push({ url: req.url, authorization: req.headers.authorization, cursor: req.headers['last-event-id'] });
      const index = requests.length; closing.push(new Promise(resolve => res.on('close', () => { closed.push(index); resolve(); })));
      current = res;
      if (req.url === '/stream/v3') {
        res.writeHead(200, { ...binaryHeaders, 'x-boilstream-stream-version':'3' });
        res.write(frame('live-ready', null, identity+'3.0000000000000000'));
      } else {
        res.writeHead(200, binaryHeaders);
      }
      res.write(frame('schema', schema));
      if (req.url === '/stream/snapshot') res.write(frame('snapshot', encode([11, null, 11])));
    });
    server.listen(0, '127.0.0.1'); await once(server, 'listening');
    t.after(async () => { server.closeAllConnections(); await new Promise(resolve => server.close(resolve)); });
    const browser = await engine.launch(); t.after(() => browser.close());
    const page = await browser.newPage(); page.setDefaultTimeout(5000); const errors = [], urls = [];
    page.on('pageerror', error => errors.push(error.message));
    page.on('request', request => urls.push(request.url()));
    const origin = `http://127.0.0.1:${server.address().port}`;
    await page.goto(origin);
    await page.locator('#endpoint').fill(`${origin}/stream/snapshot`);
    await page.locator('#token').fill(token);
    await page.locator('#start').click();
    await page.waitForFunction(() => document.querySelector('#status').textContent === 'staging snapshot');
    assert.equal(await page.locator('#rows').textContent(), '0');
    assert.equal(await page.locator('#cursor').textContent(), 'none');
    current.end(frame('snapshot-complete', '{}', 'r1.base'));
    await page.waitForFunction(() => document.querySelector('#status').textContent === 'complete');
    assert.deepEqual(JSON.parse(await page.locator('#preview').textContent()), [{value:11},{value:null},{value:11}]);
    assert.equal(await page.locator('#cursor').textContent(), 'r1.base');
    if (process.env.SSE_EXAMPLE_SCREENSHOT && name === 'chromium') await page.screenshot({ path: process.env.SSE_EXAMPLE_SCREENSHOT, fullPage: true });
    await page.locator('#token').fill(token); await page.locator('#live').click();
    await page.waitForFunction(() => document.querySelector('#status').textContent === 'live');
    assert.equal(requests[1].url, '/stream/v3');
    assert.equal(requests[1].cursor, undefined);
    current.write(frame('batch', encode([42]), identity+'0.0000000000000001'));
    await page.waitForFunction(() => document.querySelector('#rows').textContent === '1');
    assert.deepEqual(JSON.parse(await page.locator('#preview').textContent()), [{value:42}]);
    current.end(frame('refresh-required', '{"reason":"refresh_required"}'));
    await page.waitForFunction(() => document.querySelector('#status').textContent.startsWith('refresh required'));
    assert.equal(await page.locator('#rows').textContent(), '0');
    assert.equal(await page.locator('#cursor').textContent(), 'none');
    assert.ok(await page.locator('#live').isEnabled());
    await page.locator('#token').fill(token); await page.locator('#start').click();
    await page.waitForFunction(() => document.querySelector('#status').textContent === 'staging snapshot');
    current.end(frame('snapshot', 'not-arrow'));
    await page.waitForFunction(() => document.querySelector('#status').textContent.startsWith('refresh required'));
    assert.equal(await page.locator('#rows').textContent(), '0');
    assert.equal(requests.length, 3, 'terminal failures must not reconnect silently');
    await page.locator('#token').fill(token); await page.locator('#start').click();
    await page.waitForFunction(() => document.querySelector('#status').textContent === 'staging snapshot');
    current.end(frame('snapshot', encode(Array(10001).fill(1))));
    await page.waitForFunction(() => document.querySelector('#status').textContent.startsWith('refresh required'));
    assert.equal(await page.locator('#rows').textContent(), '0', 'row limit must invalidate provisional state');
    assert.equal(await page.locator('#cursor').textContent(), 'none');
    assert.equal(requests.length, 4);
    assert.ok(requests.every(r => r.cursor === undefined && r.authorization === `Bearer ${token}`));
    assert.ok(urls.every(url => url.startsWith(origin) && !url.includes(token)), 'no CDN or token URL');
    assert.equal(await page.locator('#token').inputValue(), '');
    assert.deepEqual(await page.evaluate(() => [localStorage.length, sessionStorage.length]), [0,0]);
    assert.deepEqual(errors, []);
    await Promise.all(closing);
    assert.ok([1,2,3,4].every(index => closed.includes(index)), 'all stream sockets must close');
  });
}
