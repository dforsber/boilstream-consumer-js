// Test oracle only: bounded exact identities, independent of SDK parsing/I/O.
import assert from 'node:assert/strict';

export function workload(config) {
  const { index, subscriptions, start, batches, size, intervalMs, reconnectMs, slowMs, slowEveryMs } = config;
  const stallTimeoutMs=config.stallTimeoutMs??30000;
  for (const [value, min, max] of [[index,0,9],[subscriptions,0,10],[start,0,100000],
    [batches,1,1800],[size,1,32],[intervalMs,20,2000],[reconnectMs,100,60000],
    [slowMs,0,40000],[slowEveryMs,100,180000],[stallTimeoutMs,20,30000]]) {
    assert.ok(Number.isSafeInteger(value) && value >= min && value <= max, 'workload bounds');
  }
  const end = start + batches * size;
  assert.ok(end <= 100000 && slowMs < slowEveryMs && reconnectMs > intervalMs);
  assert.ok(subscriptions > 0 || index === 0, 'only producer may omit subscriptions');
  return Object.freeze({ index, subscriptions, start, end, batches, size, intervalMs,
    reconnectMs, slowMs, slowEveryMs, stallTimeoutMs, durationMs: batches * intervalMs });
}

export function rowIndices(rows, seen, limit) {
  const indices = [], batch = new Set();
  for (const row of rows) {
    const fields = ['worker','sequence','value'].map(key => String(row[key]));
    assert.equal(fields[0], '0', 'foreign producer');
    assert.match(fields[1], /^(0|[1-9][0-9]*)$/);
    const index = Number(fields[1]);
    assert.ok(Number.isSafeInteger(index) && index < limit && index < seen.length, 'row outside issued range');
    assert.equal(fields[2], fields[1], 'corrupt value');
    assert.ok(!seen[index] && !batch.has(index), 'duplicate row');
    batch.add(index); indices.push(index);
  }
  // Validate the entire batch before the effect owner changes any retained view.
  return indices;
}

export function distribution(values) {
  assert.ok(values.every(value => Number.isFinite(value) && value >= 0));
  const sorted = [...values].sort((a,b) => a-b);
  const percentile = fraction => sorted[Math.max(0, Math.ceil(sorted.length*fraction)-1)] ?? null;
  return { count: values.length, p50: percentile(.5), p95: percentile(.95), max: sorted.at(-1) ?? null };
}
