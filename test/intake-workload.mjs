// Product qualification client only. The SDK owns TLS/H2; the Python harness
// independently verifies persisted rows. Unknown write outcomes never replay.
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { tableFromArrays, tableToIPC, Table, RecordBatch, Schema } from 'apache-arrow';
import { canonicalHttpsOrigin, trustedOwnerOrigin } from '../src/stream-routing.js';

const bounded = (value, min, max) => Number.isSafeInteger(value) && value >= min && value <= max;
export function encodeIntake(worker, batch, size) {
  assert.ok(bounded(worker, 0, 71) && bounded(batch, 0, 31) && bounded(size, 1, 4096), 'intake dimensions');
  const sequence = BigInt64Array.from({ length: size }, (_, i) => BigInt(batch * size + i));
  const inferred = tableFromArrays({ worker: new BigInt64Array(size).fill(BigInt(worker)), sequence,
    value: BigInt64Array.from(sequence, value => BigInt(worker) * 1000000n + value) });
  const schema = new Schema(inferred.schema.fields.map(field => field.clone({ nullable: true })));
  return tableToIPC(new Table(inferred.batches.map(batch => new RecordBatch(schema, batch.data))), 'stream');
}

export function capacityRefusal(response, value) {
  return [429, 503].includes(response.status) && response.headers.get('content-type') === 'application/json' &&
    response.headers.get('retry-after') === '1' && response.headers.get('x-retry-after-ms') === '100' &&
    value !== null && typeof value === 'object' && !Array.isArray(value) &&
    Object.keys(value).sort().join(',') === 'accepted,code,error,resource,retry_after_ms' &&
    typeof value.error === 'string' && value.code === 'ingestion_capacity' && value.accepted === false &&
    value.retry_after_ms === 100 && ['memory', 'allocation', 'queue', 'relay', 'setup'].includes(value.resource) &&
    (response.status === 503 || ['memory', 'queue'].includes(value.resource));
}

async function smallJson(response) {
  const reader = response.body?.getReader();
  assert.ok(reader, 'JSON body required');
  let bytes = 0, text = ''; const decoder = new TextDecoder('utf-8', { fatal: true });
  try {
    for (;;) {
      const { done, value } = await reader.read(); if (done) break;
      bytes += value.byteLength;
      if (bytes > 16384) throw new Error('JSON reply limit');
      text += decoder.decode(value, { stream: true });
    }
    return JSON.parse(text + decoder.decode());
  } catch (error) {
    await reader.cancel().catch(() => {});
    throw error;
  } finally { reader.releaseLock(); }
}
const errorType = error => ['Http2TransportError', 'AbortError', 'TimeoutError', 'TypeError', 'SyntaxError'].includes(error?.name) ? error.name : 'Error';

export async function runIntakeWorker({ fetch, origin, allowedOrigins, token, worker, batches, size, deadline,
  now = () => performance.now(), sleep = delay }) {
  assert.ok(bounded(worker, 0, 71) && bounded(batches, 1, 32) && bounded(size, 1, 4096), 'intake dimensions');
  assert.ok(Number.isFinite(deadline) && deadline >= 0 && typeof token === 'string' && token.length > 0 && token.length <= 4096 && !/\s/u.test(token));
  assert.ok(Array.isArray(allowedOrigins) && allowedOrigins.length > 0 && allowedOrigins.length <= 64);
  const trusted = new Set(allowedOrigins.map(value => { const result = canonicalHttpsOrigin(value); assert.ok(result); return result; }));
  origin = trustedOwnerOrigin(origin, trusted); assert.ok(origin, 'untrusted intake seed');
  const path = '/ingest/' + encodeURIComponent(token), outcomes = [];
  const pause = async ms => { const remaining = deadline - now(); if (remaining > 0) await sleep(Math.min(ms, remaining)); };
  const request = (url, init = {}) => fetch(url, { ...init, signal: AbortSignal.timeout(Math.max(1, Math.min(15000, Math.floor(deadline - now())))) });
  let owner;
  try {
    while (now() < deadline) {
      const response = await request(origin + path);
      if (response.status === 503) {
        await response.body?.cancel();
        outcomes.push({ worker, batch: 0, outcome: 'discovery-refused', attempted_rows: 0, accepted_rows: 0, http_status: 503 });
        await pause(1000); continue;
      }
      if (response.status !== 200) { await response.body?.cancel(); throw new Error('discovery refused'); }
      const route = await smallJson(response);
      assert.equal(route?.protocol, 'boilstream-http-ingest-route-v1');
      owner = trustedOwnerOrigin(route.endpoint, trusted); assert.ok(owner, 'untrusted intake owner'); break;
    }
  } catch (error) {
    outcomes.push({ worker, batch: 0, outcome: 'not-dispatched', attempted_rows: 0, accepted_rows: 0, error_type: errorType(error) });
    return outcomes;
  }
  if (!owner) return outcomes;
  for (let batch = 0; batch < batches && now() < deadline; batch++) {
    const body = encodeIntake(worker, batch, size);
    while (now() < deadline) {
      const started = now();
      const outcome = { worker, batch, outcome: 'uncertain', accepted_rows: 0, attempted_rows: size, wire_bytes: body.byteLength };
      try {
        const response = await request(owner + path, { method: 'POST', body, headers: { 'content-type': 'application/vnd.apache.arrow.stream' } });
        outcome.http_status = response.status;
        const value = await smallJson(response);
        if (response.status === 200 && value?.status === 'success' && Number.isSafeInteger(value.rows) && value.rows === size)
          Object.assign(outcome, { outcome: 'accepted', accepted_rows: size });
        else if (capacityRefusal(response, value))
          Object.assign(outcome, { outcome: 'refused', retry_after_ms: 100, refusal_resource: value.resource });
        else if (response.status === 429) outcome.refusal_reason = value?.error === 'Rate limit exceeded' ? 'rate_limit' : 'unclassified';
      } catch (error) { outcome.error_type = errorType(error); }
      outcome.seconds = (now() - started) / 1000; outcomes.push(outcome);
      if (outcome.outcome === 'accepted') break;
      if (outcome.outcome !== 'refused') return outcomes;
      await pause(100);
    }
  }
  return outcomes;
}
