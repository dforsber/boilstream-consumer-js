// One owned producer process. Credentials arrive only on stdin. The existing
// product parent retains provisioning, cleanup and independent SQL verification.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { isAbsolute } from 'node:path';
import { createHttp2Fetch } from '../src/native-h2.js';
import { canonicalHttpsOrigin } from '../src/stream-routing.js';
import { assertTransportDisposed } from './native-h2-assertions.js';
import { runIntakeWorker } from './intake-workload.mjs';

async function main() {
  const chunks = []; let bytes = 0;
  for await (const chunk of process.stdin) {
    bytes += chunk.length; assert.ok(bytes <= 1024 * 1024); chunks.push(chunk);
  }
  const config = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  const { tenants, workersPerTenant: width, batches, size, concurrency, maximumSeconds, allowedOrigins } = config;
  for (const [value, min, max] of [[tenants?.length, 1, 24], [width, 1, 3], [batches, 1, 32],
    [size, 1, 4096], [concurrency, 1, 24], [maximumSeconds, 1, 1200], [allowedOrigins?.length, 1, 64]])
    assert.ok(Number.isSafeInteger(value) && value >= min && value <= max, 'intake workload bounds');
  assert.ok(isAbsolute(config.ca) && allowedOrigins.every(origin => canonicalHttpsOrigin(origin) === origin));
  const pool = createHttp2Fetch({ allowedOrigins, ca: await readFile(config.ca), requestTimeoutMs: 15000, stallTimeoutMs: 15000 });
  const workers = {}, queue = [];
  for (let lane = 0; lane < width; lane++) for (let index = 0; index < tenants.length; index++) queue.push(index * width + lane);
  let position = 0;
  const deadline = performance.now() + maximumSeconds * 1000;
  try {
    await Promise.all(Array.from({ length: Math.min(concurrency, queue.length) }, async () => {
      while (position < queue.length) {
        const worker = queue[position++], tenant = tenants[Math.floor(worker / width)];
        workers[worker] = await runIntakeWorker({ fetch: pool.fetch, origin: tenant.origin, token: tenant.token,
          allowedOrigins, worker, batches, size, deadline });
      }
    }));
  } finally { await pool.close(); }
  assertTransportDisposed(pool);
  process.stdout.write(JSON.stringify({ transport: 'boilstream-consumer/native', workers, resources: pool.stats() }));
}
main().catch(() => { process.stderr.write('SDK intake qualification failed\n'); process.exitCode = 1; });
