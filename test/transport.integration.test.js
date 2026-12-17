import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:https';
import { readFileSync } from 'node:fs';
import { once } from 'node:events';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { start, marker, liveHeaders, frame, terminal } from './live-wire.js';
import { BoilStreamLiveConsumer } from 'boilstream-consumer';
import { tableFromArrays, tableToIPC } from 'apache-arrow';

const table = tableFromArrays({ value: [11, null, 11, -7] });
const ipc = Buffer.from(tableToIPC(table, 'stream')).toString('base64');
const initial = start(Buffer.from(tableToIPC(table.slice(0, 0), 'stream')).toString('base64'));
const batch = n => frame('batch', ipc, marker(n));
const options = {
  format: 'sse', getToken: () => 'a'.repeat(64), maxRetries: 0,
  onLiveStart() {}, onRefreshRequired() {}, onBatch() { assert.fail('unexpected delivery'); },
};

async function fixture(t, handler) {
  const server = createServer({
    cert: readFileSync(process.env.SSE_TEST_CERT),
    key: readFileSync(process.env.SSE_TEST_KEY),
  });
  const sockets = new Set();
  let requests = 0;
  server.on('connection', socket => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  server.on('request', (req, res) => {
    requests++;
    Promise.resolve(handler(req, res, requests)).catch(error => {
      res.destroy(error);
      t.assert.fail(error.message);
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => {
    const closed = new Promise(resolve => server.close(resolve));
    for (const socket of sockets) socket.destroy();
    await closed;
  });
  return { url: `https://127.0.0.1:${server.address().port}/stream/v3`, requests: () => requests };
}

if (process.env.SSE_TEST_UNTRUSTED) {
  test('untrusted TLS never delivers an HTTP request or Arrow data', { timeout: 5000 }, async t => {
    const server = await fixture(t, () => assert.fail('untrusted request reached handler'));
    const consumer = new BoilStreamLiveConsumer(server.url, options);
    await assert.rejects(consumer.run(), { code: 'retry_exhausted' });
    assert.equal(server.requests(), 0);
  });
} else {
  test('real TLS, fragmented Arrow and reconnect preserve exact opaque cursor and rows', { timeout: 10000 }, async t => {
    const id = marker(1);
    const headers = [], delivered = [];
    const server = await fixture(t, async (req, res, attempt) => {
      headers.push(req.headers['last-event-id']);
      assert.equal(req.url, '/stream/v3');
      assert.equal(req.headers.authorization, 'Bearer ' + 'a'.repeat(64));
      res.writeHead(200, liveHeaders);
      if (attempt === 1) {
        const wire = initial + batch(1);
        // Many socket writes split SSE field names, CRLF and base64 groups.
        for (let offset = 0; offset < wire.length; offset += 17) {
          res.write(wire.slice(offset, offset + 17));
          await nextTurn();
        }
        res.end();
      } else {
        assert.equal(attempt, 2);
        res.end(initial + batch(2) + terminal + batch(3));
      }
    });
    let refreshed = 0;
    const consumer = new BoilStreamLiveConsumer(server.url, {
      ...options, maxRetries: 1,
      onBatch: (table, cursor) => delivered.push([[...table.getChild('value')], cursor]),
      onRefreshRequired: () => { refreshed++; },
    });
    await assert.rejects(consumer.run(), { code: 'refresh_required' });
    assert.equal(refreshed, 1);
    assert.deepEqual(headers, [undefined, id]);
    assert.deepEqual(delivered, [[[11, null, 11, -7], id], [[11, null, 11, -7], marker(2)]]);
  });

  for (const failure of ['decode', 'application', 'async application']) {
    test(`V3 rejects ${failure} failure before queued cursor`, { timeout: 5000 }, async t => {
      let delivered = 0, refreshed = 0;
      const server = await fixture(t, (_req, res) => {
        res.writeHead(200, liveHeaders);
        const first = failure === 'decode' ? frame('batch', '!', marker(1)) : batch(1);
        res.end(initial + first + batch(2));
      });
      const consumer = new BoilStreamLiveConsumer(server.url, {
        ...options,
        onBatch() {
          delivered++;
          if (failure === 'async application') return Promise.reject(new Error('async failure'));
          throw new Error('sync failure');
        },
        onRefreshRequired() { refreshed++; },
      });
      await assert.rejects(consumer.run(), { code: failure === 'decode' ? 'invalid_arrow' : 'application_failed' });
      assert.equal(consumer.cursor, undefined);
      assert.equal(delivered, failure === 'decode' ? 0 : 1);
      assert.equal(refreshed, 1);
      assert.equal(server.requests(), 1);
    });
  }
}
