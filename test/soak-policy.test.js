import { test } from 'node:test';
import assert from 'node:assert/strict';
import { workload, rowIndices, distribution } from './soak-policy.mjs';

const config = { index:0, subscriptions:10, start:0, batches:1800, size:32,
  intervalMs:2000, reconnectMs:60000, slowMs:40000, slowEveryMs:180000 };
test('soak workload remains inside token, quota and exact-state bounds', () => {
  assert.equal(workload(config).durationMs, 3600000);
  assert.equal(workload({...config,start:38400}).end,96000);
  for (const change of [{subscriptions:11},{index:10},{start:99999},{intervalMs:0},
    {slowMs:180000},{batches:NaN},{reconnectMs:2000},{index:1,subscriptions:0}]) {
    assert.throws(() => workload({...config,...change}));
  }
});
test('exact soak oracle rejects duplicates, foreign, missing-type and corrupted rows atomically', () => {
  const seen = new Uint8Array(5); seen[1] = 1;
  const row = value => ({worker:0n, sequence:BigInt(value), value:BigInt(value)});
  assert.deepEqual(rowIndices([row(3),row(0)],seen,4),[3,0]);
  for (const rows of [[row(0),row(1)],[row(0),row(0)],[row(4)],
    [{...row(0),worker:1n}],[{...row(0),value:7n}], [{...row(0),sequence:null}]]) {
    assert.throws(() => rowIndices(rows,seen,4));
    assert.deepEqual([...seen],[0,1,0,0,0]);
  }
});
test('latency evidence retains tails and refuses invalid observations', () => {
  assert.deepEqual(distribution([100,1,2]),{count:3,p50:2,p95:100,max:100});
  assert.deepEqual(distribution([]),{count:0,p50:null,p95:null,max:null});
  assert.throws(() => distribution([NaN]));
});
