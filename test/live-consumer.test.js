import test from 'node:test';
import assert from 'node:assert/strict';
import { tableFromArrays, tableToIPC } from 'apache-arrow';
import { BoilStreamLiveConsumer, BoilStreamSnapshotConsumer } from '../src/index.js';
import { binaryEvent, binaryHeaders } from './binary-wire.js';

const identity = `l1.${'07'.repeat(16)}.${'1'.padStart(16,'0')}.${'13'.padStart(16,'0')}.`;
const ready = `${identity}3.${'0'.repeat(16)}`, batchId = `${identity}0.${'7'.padStart(16,'0')}`;
const table = tableFromArrays({ value: BigInt64Array.from([7n, 7n, 42n]) });
const data = tableToIPC(table, 'stream'), schema = tableToIPC(table.slice(0,0), 'stream');
const bytes = (...events) => Buffer.concat(events.map(([kind, data, cursor]) => binaryEvent(kind,data,cursor)));
function response(data, size = 1, version = '3') {
  let offset = 0;
  return new Response(new ReadableStream({pull(controller) {
    if (offset === data.length) { controller.close(); return; }
    const end = Math.min(offset + size, data.length); controller.enqueue(data.subarray(offset,end)); offset=end;
  }}), { headers: {...binaryHeaders, 'x-boilstream-stream-version':version} });
}
const options = overrides => ({getToken:()=> 'a'.repeat(64), maxRetries:0,
  onLiveStart(){}, onBatch(){}, onRefreshRequired(){}, ...overrides});

test('a response header alone cannot disable the browser read deadline', {timeout: 2000}, async () => {
  let starts = 0;
  const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
    ioTimeoutMs: 40,
    onLiveStart() { starts++; },
    fetch: async (_url, init) => {
      assert.equal(new Headers(init.headers).has('x-boilstream-quiet'), false);
      return new Response(new ReadableStream({
        start(controller) { controller.enqueue(binaryEvent('live-ready', null, ready)); },
      }), {headers: {...binaryHeaders, 'x-boilstream-stream-version':'3', 'x-boilstream-quiet':'1'}});
    },
  }));
  await assert.rejects(client.run(), {code:'retry_exhausted'});
  assert.equal(starts, 1);
});

test('immediate live starts without a snapshot and commits only after application success', async () => {
  const wire = bytes(['live-ready',null,ready],['schema',schema],['batch',data,batchId]);
  for (const size of [1,7,1024,wire.length]) {
    let client, starts=0;
    client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      fetch: async (url)=> {assert.equal(url,'https://owner.invalid/stream/v3');return response(wire,size);},
      onLiveStart: info => {starts++; assert.equal(info.historyIncluded,false); assert.equal(info.previousCursor,undefined);},
      onBatch: async (table,cursor)=> {
        assert.equal(client.cursor,undefined); assert.equal(cursor,batchId);
        assert.deepEqual([...table.getChild('value')],[7n,7n,42n]);
        await Promise.resolve();client.close();
      }, onRefreshRequired:()=>assert.fail('unexpected refresh'),
    }));
    await client.run(); assert.equal(starts,1); assert.equal(client.cursor,batchId);
  }
});

test('reconnection explicitly reports missing history and preserves previous applied cursor', async () => {
  let client;
  client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3',options({cursor:batchId,
    fetch:async(_url,init)=>{ assert.equal(init.headers['Last-Event-ID'],batchId); return response(bytes(['live-ready',null,ready])); },
    onLiveStart: info=>{ assert.equal(info.previousCursor,batchId);assert.equal(info.historyIncluded,false);client.close(); },
  }));
  await client.run();assert.equal(client.cursor,batchId);
});

test('a late publication can repeat the last raw marker on a replacement stream', async () => {
  const nextId = batchId.slice(0, -1) + '8';
  const start = [['live-ready',null,ready],['schema',schema]];
  const first = ['batch',data,batchId];
  const next = ['batch',data,nextId];
  const delivered = [];
  let attempts = 0;
  const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
    maxRetries:1, retryMinMs:1, retryMaxMs:1,
    fetch: async (_url,init) => {
      if (++attempts === 1) return response(bytes(...start,first),128);
      assert.equal(init.headers['Last-Event-ID'],batchId);
      return response(bytes(...start,first,next),128);
    },
    onBatch(rows,id) {
      delivered.push([id,rows.numRows]);
      if (id === nextId) client.close();
    },
  }));
  await client.run();
  assert.equal(attempts,2);
  assert.deepEqual(delivered,[[batchId,3],[batchId,3],[nextId,3]]);
  assert.equal(client.cursor,nextId);
});

test('overlap neither resets retries nor permits duplicate frames on the same connection', async () => {
  const start = [['live-ready',null,ready],['schema',schema]];
  const batch = ['batch',data,batchId];
  for (const repeated of [false,true]) {
    let attempts = 0, deliveries = 0;
    const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      cursor:batchId, maxRetries:1, retryMinMs:1, retryMaxMs:1,
      fetch: async () => {
        if (++attempts > 2) throw Error('unbounded overlap');
        return response(bytes(...start,batch,...(repeated ? [batch] : [])),512);
      },
      onBatch() { deliveries++; },
    }));
    await assert.rejects(client.run(),{code:repeated ? 'invalid_batch' : 'retry_exhausted'});
    assert.equal(deliveries,repeated ? 1 : 2);
    assert.equal(client.cursor,repeated ? undefined : batchId);
  }
});

test('restart identity and wrong protocol require refresh before delivering rows', async () => {
  for (const [wire,version] of [
    [bytes(['live-ready',null,ready.replace('07','08')]),'3'],
    [bytes(['live-ready',null,ready]),'1'],
    [bytes(['schema',schema],['batch',data,batchId]),'3'],
  ]) {
    let refreshed=0;
    const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3',options({cursor:batchId,
      fetch:async()=>response(wire,7,version), onBatch:()=>assert.fail('invalid generation delivered'),
      onRefreshRequired:()=>{refreshed++;},
    }));
    await assert.rejects(client.run()); assert.equal(refreshed,1);assert.equal(client.cursor,undefined);
  }
});

test('live timing has its own partition and never needs catalog publication clocks', async () => {
  const sample={row_start:0,rows:3,ingress_to_live_enqueue_us:100,pipeline_us:[10,20,30,40]};
  const timing=JSON.stringify({version:2,cursor:batchId,samples:[sample]});
  const wire=bytes(['live-ready',null,ready],['schema',schema],['timing',timing],['batch',data,batchId]);
  let client;
  client=new BoilStreamLiveConsumer('https://owner.invalid/stream/v3',options({serverTiming:true,
    fetch:async()=>response(wire,17),onBatch:(_table,_cursor,context)=>{assert.deepEqual(context.serverTiming,[sample]);client.close();},
  }));
  await client.run();assert.equal(client.cursor,batchId);
});

test('snapshot consumers cannot silently select immediate live', () => {
  assert.throws(()=>new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v3',options({})),{code:'invalid_endpoint'});
  assert.throws(()=>new BoilStreamLiveConsumer('https://owner.invalid/stream/snapshot',options({})),{code:'invalid_endpoint'});
});

function historyCursor(ranges, topic = 1n) {
  const raw = Buffer.alloc(58 + 17 * ranges.length);
  raw.fill(1, 0, 16); raw.writeBigUInt64BE(topic, 16); raw.fill(2, 24, 56);
  raw.writeUInt16BE(ranges.length, 56);
  ranges.forEach(([pipeline, first, last], index) => {
    const offset = 58 + 17 * index;
    raw[offset] = pipeline; raw.writeBigUInt64BE(first, offset + 1); raw.writeBigUInt64BE(last, offset + 9);
  });
  return `r1.${raw.toString('base64url')}`;
}
const liveId = (pipeline, sequence) => `${identity}${pipeline}.${sequence.toString(16).padStart(16, '0')}`;

test('history coverage merges exact whole batches without treating gaps or equal rows as duplicates', async () => {
  const { createLiveHistoryCoverage } = await import('../src/index.js');
  const covered = createLiveHistoryCoverage(historyCursor([[0, 7n, 7n], [0, 9n, 9n], [2, 0xffffffffffffffffn, 0xffffffffffffffffn]]), ready);
  assert.equal(covered(liveId(0, 7n)), true);
  assert.equal(covered(liveId(0, 8n)), false);
  assert.equal(covered(liveId(1, 7n)), false);
  assert.equal(covered(liveId(2, 0xffffffffffffffffn)), true);
  // The snapshot includes batch 7's two identical rows. Batch 8 remains live;
  // an equal business value is not a reason to discard it or collapse rows.
  const snapshot = [7n, 7n, 9n];
  const pending = [[liveId(0, 7n), [7n, 7n]], [liveId(0, 8n), [7n]]];
  assert.deepEqual([...snapshot, ...pending.filter(([cursor]) => !covered(cursor)).flatMap(([, rows]) => rows)], [7n, 7n, 9n, 7n]);
  assert.equal(createLiveHistoryCoverage(historyCursor([]), ready)(batchId), false);
});

test('history coverage rejects restart, owner/table replacement and malformed interval claims', async () => {
  const { createLiveHistoryCoverage } = await import('../src/index.js');
  const valid = historyCursor([[0, 7n, 7n]]), covered = createLiveHistoryCoverage(valid, ready);
  for (const cursor of [ready, batchId.replace('07', '08'), batchId.replace('.0000000000000013.', '.0000000000000014.'), 'r1.invalid']) {
    assert.throws(() => covered(cursor), TypeError);
  }
  for (const cursor of [historyCursor([[0, 9n, 8n]]), historyCursor([[3, 0n, 1n]]),
    historyCursor([[0, 7n, 7n], [0, 8n, 8n]]), historyCursor([[1, 7n, 7n], [0, 9n, 9n]]),
    historyCursor([], 2n), valid + '=', 'r1.a', 'r1.' + 'A'.repeat(8192),
    historyCursor(Array.from({ length: 257 }, (_, i) => [0, BigInt(i * 2), BigInt(i * 2)]))]) {
    assert.throws(() => createLiveHistoryCoverage(cursor, ready), TypeError);
  }
  assert.throws(() => createLiveHistoryCoverage(valid, undefined), TypeError);
  assert.throws(() => createLiveHistoryCoverage(valid, batchId), TypeError);
});

test('snapshot completion exposes optional server binding without breaking older servers', async () => {
  const cursor = historyCursor([[0, 7n, 7n]]);
  for (const binding of [undefined, ready]) {
    let client, completed = false;
    const wire = bytes(['schema', schema], ['snapshot', data], ['snapshot-complete', null, cursor]);
    client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', {
      getToken: () => 'a'.repeat(64), maxRetries: 0,
      fetch: async () => {
        const res = response(wire, 17, '1');
        if (binding) res.headers.set('x-boilstream-live-identity', binding);
        return res;
      },
      onSnapshotStart() {}, onSnapshot() {}, onSnapshotDiscard() {}, onBatch() {},
      onRefreshRequired() { assert.fail('unexpected refresh'); },
      onSnapshotComplete(id, context) {
        assert.equal(id, cursor); assert.equal(context.liveIdentity, binding);
        completed = true; client.close();
      },
    });
    await client.run(); assert.equal(completed, true);
  }
});

test('retired subscriptions cannot trigger fallback or leak credentials', () => {
  for (const suffix of ['v2', 'v2/owner']) {
    assert.throws(() => new BoilStreamSnapshotConsumer('https://owner.invalid/stream/' + suffix, {
      getToken: () => assert.fail('requested token'), onSnapshotStart(){}, onSnapshot(){},
      onSnapshotComplete(){}, onSnapshotDiscard(){}, onBatch(){}, onRefreshRequired(){},
    }), {code: 'invalid_endpoint'});
  }
});

test('one finite read stops at the sealed cut without opening a second tail', async () => {
  const cursor = historyCursor([[0, 7n, 7n]]);
  const wire = bytes(['schema', schema], ['snapshot', data], ['snapshot-complete', null, cursor]);
  let requests = 0, applied = 0;
  const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot', {
    getToken: () => 'a'.repeat(64), maxRetries: 0,
    fetch: async () => { requests++; return response(wire, 17, '1'); },
    onSnapshotStart(){}, onSnapshot(){}, onSnapshotDiscard(){assert.fail('complete read discarded');},
    onRefreshRequired(){assert.fail('unexpected refresh');},
    onSnapshotComplete(id){ assert.equal(id, cursor); applied++; }
  });
  await client.run();
  assert.equal(requests, 1);
  assert.equal(applied, 1);
  assert.equal(client.cursor, cursor);
});

test('credential denial stops immediately, only temporary failures consume retries', async () => {
  const { TemporaryCredentialError } = await import('../src/index.js');
  for (const temporary of [false, true]) {
    let calls = 0, refreshed = 0;
    const c = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      maxRetries: 2, retryMinMs: 1, retryMaxMs: 1,
      getToken() { calls++; throw temporary ? new TemporaryCredentialError() : Error('denied'); },
      fetch: () => assert.fail('must not fetch'), onRefreshRequired() { refreshed++; },
    }));
    await assert.rejects(c.run(), {code: temporary ? 'retry_exhausted' : 'authentication_failed'});
    assert.equal(calls, temporary ? 3 : 1);
    assert.equal(refreshed, temporary ? 0 : 1);
  }
});

test('handover keeps a committed marker on same-owner reconnect only', async () => {
  const { HandoverSession } = await import('../src/index.js');
  for (const move of [false, true]) {
    const seen = [];
    let routes = 0;
    const c = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      ownerRouting: {allowedOrigins:['https://second.invalid'],handover:new HandoverSession()},
      maxRetries:1,retryMinMs:1,retryMaxMs:1,
      fetch: async (url, init) => {
        if (url.endsWith('/owner')) return Response.json({
          protocol:'boilstream-http-stream-route-v1',
          endpoint: ++routes === 2 && move ? 'https://second.invalid' : 'https://owner.invalid'
        });
        seen.push(new Headers(init.headers).get('last-event-id'));
        if (seen.length === 2) return new Response(null,{status:403});
        return response(bytes(['live-ready',null,ready],['schema',schema],['batch',data,batchId]),4096);
      }
    }));
    await assert.rejects(c.run(), {code:'http_refused'});
    assert.deepEqual(seen,[null,move ? null : batchId]);
  }
});

test('one API identity across imports and explicit legacy tail only', async () => {
  const root = await import('boilstream-consumer'), alias = await import('boilstream-consumer/live');
  assert.equal(root, alias);
  const wire = bytes(['schema',schema],['snapshot-complete',null,'r1.base'],['batch',data,'r1.next']);
  const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v2',options({
    mode:'legacy', fetch: async () => response(wire,4096,'1'),
    onSnapshotStart(){},onSnapshot(){},onSnapshotComplete(){},onSnapshotDiscard(){},
    onBatch(){client.close();},
  }));
  await client.run();
  assert.equal(client.cursor,'r1.next');
});

test('only unexpected loss of an admitted snapshot signals transport loss', async () => {
  for (const outcome of ['complete','truncated','closed','refused']) {
    let lost = 0;
    const wire = bytes(['schema',schema], ...(outcome === 'complete' ? [['snapshot-complete',null,'r1.base']] : []));
    const client = new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot',options({
      fetch:async () => outcome === 'refused' ? new Response(null,{status:403}) : response(wire,4096,'1'),
      onSnapshotStart(){if(outcome === 'closed') client.close();},onSnapshot(){},onSnapshotComplete(){},onSnapshotDiscard(){},
      onTransportLost(){lost++; throw Error('observer');},
    }));
    if (outcome === 'truncated' || outcome === 'refused') await assert.rejects(client.run());
    else await client.run();
    assert.equal(lost, outcome === 'truncated' ? 1 : 0, outcome);
  }
});

test('schema comparison is bound to the wire schema before exposing it', async () => {
  const other = tableToIPC(tableFromArrays({different: BigInt64Array.from([1n])}),'stream');
  const wire = bytes(['live-ready',null,ready],['schema',schema],['batch',other,batchId]);
  const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3',options({
    fetch: async () => response(wire,4096),
    onSchema(s){ s.fields[0].name='different'; },
  }));
  await assert.rejects(client.run(),{code:'schema_mismatch'});
});

test('only negotiated handover can switch, even when discovery returns the prior owner', async () => {
  const { HandoverSession } = await import('../src/index.js');
  const notice = JSON.stringify({operation:'00000000-0000-4000-8000-000000000001',
    attempt:'1', generation:'1', ttl_ms:100, action:'switch', endpoint:null});
  const wire = bytes(['live-ready',null,ready], ['schema',schema], ['batch',data,batchId], ['handover',notice]);
  for (const negotiated of [false,true]) {
    const seen = [];
    const client = new BoilStreamLiveConsumer('https://owner.invalid/stream/v3', options({
      ownerRouting:{allowedOrigins:[],handover:new HandoverSession()},
      maxRetries:1,retryMinMs:1,retryMaxMs:1,
      fetch: async (url, init) => {
        if (url.endsWith('/owner')) return Response.json({
          protocol:'boilstream-http-stream-route-v1',endpoint:'https://owner.invalid'
        });
        seen.push(new Headers(init.headers).get('last-event-id'));
        if (seen.length === 2) return new Response(null,{status:403});
        const result = response(wire,4096);
        if (negotiated) result.headers.set('x-boilstream-handover','1');
        return result;
      }
    }));
    await assert.rejects(client.run(),{code:negotiated ? 'http_refused' : 'invalid_control'});
    assert.deepEqual(seen,negotiated ? [null,null] : [null]);
  }
});
