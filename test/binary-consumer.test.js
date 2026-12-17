import test from 'node:test';
import assert from 'node:assert/strict';
import { tableFromArrays, tableToIPC } from 'apache-arrow';
import { BoilStreamSnapshotConsumer, decodeBinaryArrowIPC } from '../src/index.js';
import { BINARY_CONTENT_TYPE, BINARY_VERSION_HEADER } from '../src/binary-frame.js';

const table = tableFromArrays({ value: BigInt64Array.from([9007199254740993n, -7n, 9007199254740993n]) });
const ipc = tableToIPC(table, 'stream'), schema = tableToIPC(table.slice(0, 0), 'stream');
const pad = n => (n + 7) & ~7;
function frame(kind, payload = new Uint8Array(), cursor = '') {
  const id = new TextEncoder().encode(cursor);
  const bytes = new Uint8Array(16 + pad(id.length) + pad(payload.length));
  const view = new DataView(bytes.buffer);
  bytes.set([66,83,70,49,kind,0]); view.setUint16(6,id.length); view.setUint32(8,payload.length);
  bytes.set(id,16); bytes.set(payload,16+pad(id.length)); return bytes;
}
const join = (...parts) => {
  const bytes = new Uint8Array(parts.reduce((n,p) => n+p.length,0));
  let offset=0; for(const part of parts){bytes.set(part,offset);offset+=part.length;} return bytes;
};
const identity = 'l1.'+'a'.repeat(32)+'.'+'b'.repeat(16)+'.'+'c'.repeat(16)+'.';
const ready = identity+'3.'+'0'.repeat(16), base = identity+'0.'+'1'.repeat(16);
const next = identity+'0.'+'2'.repeat(16), later = identity+'0.'+'3'.repeat(16);
function response(bytes, chunkSize, version = '1') {
  let offset = 0;
  return new Response(new ReadableStream({ pull(controller) {
    if(offset===bytes.length) {controller.close();return;}
    const end=Math.min(offset+chunkSize,bytes.length);
    controller.enqueue(bytes.subarray(offset,end));offset=end;
  }}), {headers:{'content-type':BINARY_CONTENT_TYPE,[BINARY_VERSION_HEADER]:version}});
}
const options = overrides => ({getToken:()=> 'a'.repeat(64),
  onSnapshotStart(){},onSnapshot(){},onSnapshotComplete(){},onSnapshotDiscard(){},
  onBatch(){},onRefreshRequired(){}, maxRetries:0,...overrides});

test('default binary negotiation keeps snapshot, exact Arrow values and committed cursor semantics', async () => {
  const bytes=join(frame(1,schema),frame(2,ipc),frame(3,undefined,'r1.base'),frame(4,ipc,'r1.next'));
  for(const size of [1,3,7,16,24,64,1024,bytes.length]) {
    const rows=[], commits=[];let client;
    client=new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot',options({
      fetch: async (_url, init)=>{
        assert.equal(init.headers.Accept,BINARY_CONTENT_TYPE);
        assert.equal(init.headers.Authorization,`Bearer ${'a'.repeat(64)}`);
        return response(bytes,size);
      },
      onSnapshot:t=>rows.push([...t.getChild('value')]),
      onSnapshotComplete:id=>commits.push(id),
      onBatch:async(t,id)=>{
        assert.equal(client.cursor,'r1.base');
        rows.push([...t.getChild('value')]);
        await Promise.resolve();commits.push(id);client.close();
      },
      onRefreshRequired:()=>assert.fail('valid binary stream required refresh'),
    }));
    await client.run();
    assert.deepEqual(commits,['r1.base']);
    assert.equal(client.cursor,'r1.base');
    assert.deepEqual(rows,[[9007199254740993n,-7n,9007199254740993n]]);
  }
});

test('truncated snapshot never advances coverage', async () => {
  const bytes=join(frame(1,schema),frame(2,ipc).subarray(0,30));
  const client=new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot',options({
    fetch:async()=>response(bytes,7),onBatch:()=>assert.fail('incomplete batch delivered'),
    onRefreshRequired:()=>assert.fail('transport truncation is resumable'),
  }));
  await assert.rejects(client.run(),{code:'retry_exhausted'});
  assert.equal(client.cursor,undefined);
});

test('binary IPC accepts unaligned byte views without losing int64 precision', () => {
  const offset=new Uint8Array(ipc.length+1);offset.set(ipc,1);
  assert.deepEqual([...decodeBinaryArrowIPC(offset.subarray(1)).getChild('value')],
    [9007199254740993n,-7n,9007199254740993n]);
  assert.throws(()=>decodeBinaryArrowIPC(offset.subarray(1,-1)));
});

test('binary timing is paired with its exact batch and cancellation waits for commit', async () => {
  const sample={row_start:0,rows:3,ingress_to_live_enqueue_us:123,
    pipeline_us:[10,20,30,63]};
  const timing=new TextEncoder().encode(JSON.stringify({version:2,cursor:next,samples:[sample]}));
  const bytes=join(frame(8,undefined,ready),frame(1,schema),frame(5),frame(7,timing),frame(4,ipc,next),frame(4,ipc,later));
  let calls=0, client, commit, entered;
  const hold=new Promise(resolve=>{commit=resolve;});
  const started=new Promise(resolve=>{entered=resolve;});
  client=new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v3',options({
    mode:'live', onLiveStart(){}, cursor:base,serverTiming:true,fetch:async()=>response(bytes,bytes.length,"3"),
    onSnapshotStart:()=>assert.fail('resume must not restart snapshot'),
    onBatch:async(_table,id,{serverTiming})=>{
      calls++;assert.equal(id,next);assert.deepEqual(serverTiming,[sample]);
      entered();await hold;
    },
    onRefreshRequired:()=>assert.fail('cancellation must retain committed view'),
  }));
  const running=client.run(); await started;
  client.close(); assert.equal(client.cursor,base);
  commit();await running;
  assert.equal(calls,1);assert.equal(client.cursor,next);
});

test('optional pipeline attribution rejects missing time and invalid boundaries before applying data', async () => {
  for (const pipeline_us of [null, [], [1,2,3,-1], [1,2,3,4], [1,2,3,120], [1,2,3,116.5], [1,2,3,4,5,6,7,8,1.5],
    [1,2,3,4,5,6,7,8,Number.MAX_SAFE_INTEGER], [10,20,30,10,20,20,13,1,1],
    [10,20,30,10,20,20,14,20,24]]) {
    const sample={row_start:0,rows:3,ingress_to_live_enqueue_us:123,pipeline_us};
    const timing=new TextEncoder().encode(JSON.stringify({version:2,cursor:next,samples:[sample]}));
    const bytes=join(frame(8,undefined,ready),frame(1,schema),frame(7,timing),frame(4,ipc,next));
    let applied=0, client;
    client=new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v3',options({
      mode:'live', onLiveStart(){}, cursor:base,serverTiming:true,fetch:async()=>response(bytes,7,"3"),
      onBatch:()=>{applied++;client.close();},
    }));
    await assert.rejects(client.run(),{code:'invalid_timing'});
    assert.equal(applied,0);assert.equal(client.cursor,undefined);
  }
});

test('binary negotiation mismatch refuses data and invalidates the generation', async () => {
  let refreshed=0;
  const client=new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot',options({
    fetch:async()=>new Response('event: heartbeat\ndata: \n\n',{
      headers:{'content-type':'text/event-stream','x-boilstream-sse-version':'2'}}),
    onRefreshRequired:()=>{refreshed++;},
  }));
  await assert.rejects(client.run(),{code:'protocol_mismatch'});
  assert.equal(client.cursor,undefined);assert.equal(refreshed,1);
});


test('validated binary callbacks retain original IPC for persistence without re-encoding', async () => {
  const bytes=join(frame(1,schema),frame(2,ipc),frame(3,undefined,'r1.base'),frame(4,ipc,'r1.next'));
  for (const size of [1, 17, bytes.length]) {
    const retained=[]; let client;
    function capture(t, context) {
      assert.ok(context.arrowIPC instanceof Uint8Array);
      assert.deepEqual(context.arrowIPC, ipc);
      if (size === bytes.length) assert.equal(context.arrowIPC.buffer, bytes.buffer);
      assert.deepEqual([...decodeBinaryArrowIPC(context.arrowIPC).getChild('value')], [...t.getChild('value')]);
      retained.push(context.arrowIPC);
    }
    client=new BoilStreamSnapshotConsumer('https://owner.invalid/stream/snapshot',options({
      fetch:async()=>response(bytes,size),
      onSnapshot:capture,
      onBatch:async(t,id,context)=>{ capture(t,context); await Promise.resolve(); client.close(); },
    }));
    await client.run();
    assert.equal(retained.length,1);
    for (const raw of retained) assert.deepEqual(raw,ipc); // Payloads survive subsequent frames/close.
    assert.equal(client.cursor,'r1.base');
  }
});

test('persistence callback failure does not commit its cursor or deliver later payloads', async () => {
  const bytes=join(frame(8,undefined,ready),frame(1,schema),frame(4,ipc,next),frame(4,ipc,later));
  let calls=0, refreshes=0, client;
  client=new BoilStreamSnapshotConsumer('https://owner.invalid/stream/v3',options({
    mode:'live', onLiveStart(){}, cursor:base, fetch:async()=>response(bytes,bytes.length,"3"),
    onBatch:async(_t,_id,context)=>{
      assert.deepEqual(context.arrowIPC,ipc); calls++;
      assert.equal(client.cursor,base);
      await Promise.resolve(); throw Error('local write failed');
    },
    onRefreshRequired(){ refreshes++; },
  }));
  await assert.rejects(client.run(),{code:'application_failed'});
  assert.equal(calls,1); assert.equal(refreshes,1); assert.equal(client.cursor,undefined);
});
