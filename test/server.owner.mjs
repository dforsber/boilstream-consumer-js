// Private fixture stdin/stdout adapter for real product ownership handoffs.
// Reuse the actual SDK, parser and verified native transport. Never log tokens.
import assert from 'node:assert/strict';
import { assertTransportDisposed } from './native-h2-assertions.js';
import { readFileSync } from 'node:fs';
import { BoilStreamSnapshotConsumer } from '../src/index.js';
import { createHttp2Fetch } from '../src/native-h2.js';

const canonicalRows = rows => rows.map(row => JSON.stringify(row.map(String))).sort();
async function main() {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of process.stdin) {
    bytes += chunk.length;
    assert.ok(bytes <= 65536, 'fixture input limit');
    chunks.push(chunk);
  }
  const config = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  assert.ok(['snapshot', 'resume-schema', 'resume-rows'].includes(config.mode));
  assert.ok(Array.isArray(config.expectedRows) && config.expectedRows.length <= 128);
  assert.ok(config.expectedRows.every(row => Array.isArray(row) && row.length === 3 && row.every(Number.isSafeInteger)));
  assert.equal(config.mode === 'snapshot', config.cursor === undefined);
  if (config.mode === 'resume-schema') assert.equal(config.expectedRows.length, 0);
  const expected = canonicalRows(config.expectedRows);
  const pool = createHttp2Fetch({ allowedOrigins: config.allowedOrigins, ca: readFileSync(config.ca) });
  let rows = [], snapshots = 0, discarded = 0, refreshed = 0, schemas = 0, expired = false;
  const append = table => {
    assert.ok(rows.length + table.numRows <= 128, 'fixture row limit');
    rows.push(...table.toArray().map(row => ['worker', 'sequence', 'value'].map(key => String(row[key]))));
  };
  const consumer = new BoilStreamSnapshotConsumer(config.endpoint, {
    fetch: pool.fetch, ownerRouting: { allowedOrigins: config.allowedOrigins },
    getToken: () => config.token, cursor: config.cursor,
    retryMinMs: 100, retryMaxMs: 1000, maxRetries: 8, ioTimeoutMs: 10000,
    onSchema(_schema, cursor) {
      schemas++;
      if (config.mode === 'resume-schema') {
        assert.equal(cursor, config.cursor);
        consumer.close();
      }
    },
    onSnapshotStart() { assert.equal(config.mode, 'snapshot'); snapshots++; rows = []; },
    onSnapshot: append,
    onSnapshotComplete() { assert.deepEqual(canonicalRows(rows), expected); consumer.close(); },
    onSnapshotDiscard() { discarded++; rows = []; },
    onBatch(table) {
      assert.equal(config.mode, 'resume-rows');
      append(table);
      assert.ok(rows.length <= expected.length, 'unexpected replay rows');
      if (rows.length === expected.length) {
        assert.deepEqual(canonicalRows(rows), expected);
        consumer.close();
      }
    },
    onRefreshRequired() { refreshed++; },
  });
  const timer = setTimeout(() => { expired = true; consumer.close(); }, 20000);
  try {
    await consumer.run();
    assert.equal(expired, false, 'fixture deadline');
    assert.equal(refreshed, 0);
    assert.ok(schemas > 0);
    assert.deepEqual(canonicalRows(rows), expected);
    assert.match(consumer.cursor, /^r1\./);
    assert.equal(config.mode === 'snapshot', snapshots > 0);
    await pool.close();
    assertTransportDisposed(pool);
    process.stdout.write(JSON.stringify({ cursor: consumer.cursor, rows: rows.length, snapshots, discarded, schemas }) + '\n');
  } finally {
    clearTimeout(timer);
    consumer.close();
    await pool.close();
  }
}
main().catch(error => {
  // Error messages/URLs can carry fixture credentials; expose only known SDK codes.
  const code = typeof error.code === 'string' && /^[a-z_]{1,64}$/.test(error.code) ? error.code : 'fixture_failed';
  process.stderr.write(code + '\n');
  process.exitCode = 1;
});
