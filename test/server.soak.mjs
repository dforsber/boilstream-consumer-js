// One ordinary native client process. The existing product parent owns actors,
// the phase barrier, process supervision, resource samples and final shutdown.
import assert from 'node:assert/strict';
import { channel } from 'node:diagnostics_channel';
import { assertTransportDisposed } from './native-h2-assertions.js';
import { readFile, writeFile, rename } from 'node:fs/promises';
import { isAbsolute, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { tableFromArrays, tableToIPC, Table, RecordBatch, Schema } from 'apache-arrow';
import { BoilStreamLiveConsumer, BoilStreamSnapshotConsumer } from '../src/index.js';
import { createHttp2Fetch } from '../src/native-h2.js';
import { workload, rowIndices, distribution } from './soak-policy.mjs';

let diagnose=async()=>{};
async function main() {
  const chunks = []; let bytes = 0;
  for await (const chunk of process.stdin) {
    bytes += chunk.length; assert.ok(bytes <= 65536); chunks.push(chunk);
  }
  const config = JSON.parse(Buffer.concat(chunks).toString('utf8')), plan = workload(config);
  assert.ok(isAbsolute(config.directory));
  assert.equal(Boolean(config.ingestToken), plan.index === 0);
  assert.equal(config.allowedOrigins.length,1);
  assert.equal(config.endpoint,config.allowedOrigins[0]+'/stream/v3');
  assert.equal(config.ingestEndpoint,config.allowedOrigins[0]);
  const file = name => join(config.directory, name);
  const read = async name => JSON.parse(await readFile(file(name), 'utf8'));
  const write = async (name, value) => {
    await writeFile(file(name+'.tmp'), JSON.stringify(value), { mode:0o600 });
    await rename(file(name+'.tmp'), file(name));
  };
  const pool = createHttp2Fetch({ allowedOrigins:config.allowedOrigins, ca:await readFile(config.ca),stallTimeoutMs:plan.stallTimeoutMs });
  const states = Array.from({length:plan.subscriptions}, () => ({
    seen:new Uint8Array(plan.end), live:new Uint8Array(plan.end), rows:0, ready:false, starts:0, reconnects:0,
    opensAfterReady:0, pauses:0, slowAt:0, consumer:null, run:null,
  }));
  states.forEach((state,index)=>{state.slow=Boolean(plan.slowMs && index===states.length-1);});
  diagnose=error=>write(`failure-${plan.index}.json`,{
    stack:String(error.stack).split('\n').filter(line=>/^\s+at /.test(line)),
    streams:states.map(state=>({opens:state.opensAfterReady,reconnects:state.reconnects,pauses:state.pauses})),
  });
  const delivery = [], slowDelivery = [], acknowledgements = [], sent = [];
  const requestStages = [], transportStages = [], deliveryStages = [];
  const timingChannel = channel('boilstream.http2.request');
  const captureTiming = value => { if (transportStages.length < plan.batches * 6) transportStages.push(value); };
  timingChannel.subscribe(captureTiming);
  let stopping=false, failure, phaseStart=0, issued=plan.start, accepted=0, maximumSessions=0, refreshes=0, discards=0;
  const captureFailure = error => { failure ??= error; };
  const check = () => { if (failure) throw failure; };
  const apply = async (state, table) => {
    const indices = rowIndices(table.toArray(),state.live,plan.end);
    const timing = indices.length ? await read('producer.json') : [];
    const now = Date.now();
    const batches = new Set();
    for (const index of indices) {
      state.live[index] = 1;
      if (!state.seen[index]) { state.seen[index] = 1; state.rows++; }
      batches.add(Math.floor((index-plan.start)/plan.size));
    }
    for (const batch of batches) {
      assert.ok(batch >= 0 && Number.isFinite(timing[batch]) && timing[batch] <= now);
      (state.slow?slowDelivery:delivery).push(now-timing[batch]);
    }
  };
  function start(state, index, cursor) {
    state.starts++;
    const consumer = new BoilStreamLiveConsumer(config.endpoint, {
      cursor, ownerRouting:{allowedOrigins:config.allowedOrigins},
      serverTiming: config.serverTiming === true,
      fetch: async (url, options) => {
        if (new URL(url).pathname === '/stream/v3' && state.ready) state.opensAfterReady++;
        return pool.fetch(url,options);
      },
      getToken: ({unauthorized}) => { assert.equal(unauthorized,false); return config.token; },
      ioTimeoutMs:30000,
      async onLiveStart({ markSnapshotApplied }) {
        // This bounded synthetic fixture has unique integer keys. Validate
        // duplicates within each source before merging the intentional overlap.
        if (state.ready || plan.start) {
          const staged = new Uint8Array(plan.end);
          const history = new BoilStreamSnapshotConsumer(config.allowedOrigins[0]+'/stream/snapshot', {
            fetch: pool.fetch, ownerRouting: { allowedOrigins: config.allowedOrigins },
            getToken: () => config.token,
            onSnapshotStart() { staged.fill(0); },
            onSnapshot(table) {
              for (const id of rowIndices(table.toArray(), staged, plan.end)) staged[id] = 1;
            },
            onSnapshotComplete() {
              if (!state.ready) assert.equal(staged.reduce((a,b)=>a+b,0), plan.start);
              for (let id=0; id<staged.length; id++) {
                if (staged[id] && !state.seen[id]) { state.seen[id]=1; state.rows++; }
              }
              markSnapshotApplied();
            },
            onSnapshotDiscard() { discards++; },
            onRefreshRequired() { refreshes++; },
          });
          await history.run();
        }
        state.ready=true;
      },
      onRefreshRequired() { refreshes++; },
      async onBatch(table, _cursor, context) {
        if (context.serverTiming && deliveryStages.length < plan.batches * plan.subscriptions)
          deliveryStages.push({ stream: index, receivedAt: Date.now(),
            samples: context.serverTiming.map(sample => ({ ...sample,
              firstSequence: Number(table.get(sample.row_start).sequence) })) });
        if (plan.slowMs && index === plan.subscriptions-1 && Date.now() >= state.slowAt) {
          state.pauses++; state.slowAt=Date.now()+plan.slowEveryMs;
          await sleep(plan.slowMs);
        }
        // Even a concurrent close waits for this callback to commit its view;
        // the marker identifies the source but never resumes history.
        try { await apply(state,table); }
        catch(error) { captureFailure(error); throw error; }
      },
    });
    state.consumer=consumer;
    state.run=consumer.run().then(() => {
      if (!stopping && !state.restarting) throw new Error('unexplained stream closure');
    }).catch(captureFailure);
  }
  let observation;
  try {
    for (const [index,state] of states.entries()) start(state,index);
    const admittedDeadline=Date.now()+45000;
    while (!states.every(state=>state.ready)) {
      check(); assert.ok(Date.now()<admittedDeadline,'snapshot admission deadline'); await sleep(20);
    }
    await write(`ready-${plan.index}.json`,{ready:true,subscriptions:states.length});
    let control;
    do { check(); control=await read('control.json'); assert.equal(control.stop,false); await sleep(20); }
    while (!control.start);
    phaseStart=control.startedAt;
    assert.ok(Number.isSafeInteger(phaseStart) && Date.now()-phaseStart<5000);
    for (const state of states) state.slowAt=phaseStart+plan.slowEveryMs;
    let nextReconnect=phaseStart+plan.reconnectMs;
    const observe = async () => {
      while (!stopping) {
        check(); const stats=pool.stats(); maximumSessions=Math.max(maximumSessions,stats.sessions);
        assert.ok(stats.sessions<=1 && stats.active<=plan.subscriptions+2 && stats.pending<=plan.subscriptions+2);
        await write(`progress-${plan.index}.json`,{rows:states.map(s=>s.rows),accepted,issued,
          sessions:stats.sessions,active:stats.active,pending:stats.pending});
        if ((await read('control.json')).stop) throw new Error('parent stopped phase');
        await sleep(200);
      }
    };
    observation=observe().catch(captureFailure);
    const reconnect = async () => {
      // Avoid interrupting the deliberately stalled callback; other streams
      // and the POST share this same pool throughout the targeted reconnect.
      const state=states[0]; if (!state || (plan.slowMs && states.length===1)) return;
      state.restarting=true; state.consumer.close(); await state.run; check();
      const cursor=state.consumer.cursor; if (cursor !== undefined) assert.match(cursor,/^l1\./);
      state.reconnects++; start(state,0,cursor); state.restarting=false;
    };
    const deadline=phaseStart+plan.durationMs;
    let batch=0;
    while (Date.now()<deadline || (plan.index===0 && batch<plan.batches)) {
      check();
      if (Date.now()>=nextReconnect) { await reconnect(); nextReconnect=Date.now()+plan.reconnectMs; }
      if (plan.index===0 && batch<plan.batches && Date.now()>=phaseStart+batch*plan.intervalMs) {
        const sequence=BigInt64Array.from({length:plan.size},(_,i)=>BigInt(issued+i));
        const inferred=tableFromArrays({worker:new BigInt64Array(plan.size),sequence,value:sequence.slice()});
        // Match the fixture's nullable BIGINT columns even when this batch has
        // no null values. Inference otherwise declares non-nullable fields.
        const schema=new Schema(inferred.schema.fields.map(field=>field.clone({nullable:true})));
        const table=new Table(inferred.batches.map(batch=>new RecordBatch(schema,batch.data)));
        const body=new Uint8Array(tableToIPC(table,'stream'));
        const preparedAt = performance.now();
        sent.push(Date.now()); await write('producer.json',sent); issued+=plan.size;
        // A missing/ambiguous acknowledgement terminates this phase. No POST retry.
        const fetchAt = performance.now();
        const response=await pool.fetch(config.ingestEndpoint+'/ingest/'+config.ingestToken,
          {method:'POST',headers:{'content-type':'application/vnd.apache.arrow.stream',
            ...(config.serverTiming === true ? {'x-boilstream-timing':'1'} : {})},body});
        const headersAt = performance.now();
        assert.equal(response.status,200,'ingestion refused');
        const ack=JSON.parse(await response.text());
        assert.equal(ack.status,'success'); assert.equal(ack.rows,plan.size);
        const acknowledgedAt = performance.now();
        requestStages.push({ batch, serverOperation: response.headers.get('x-boilstream-diagnostic-id'),
          clientFileMs: fetchAt - preparedAt, headersMs: headersAt - fetchAt,
          responseBodyMs: acknowledgedAt - headersAt, fetchToAckMs: acknowledgedAt - fetchAt });
        acknowledgements.push(Date.now()-sent.at(-1)); accepted+=plan.size; batch++;
      }
      assert.ok(Date.now()<deadline+60000,'producer deadline'); await sleep(10);
    }
    const drainDeadline=Date.now()+90000;
    while (!states.every(state=>state.rows===plan.end)) {
      check(); assert.ok(Date.now()<drainDeadline,'exact delivery deadline'); await sleep(20);
    }
    check(); stopping=true;
    await observation;
    for (const state of states) state.consumer.close();
    await Promise.all(states.map(state=>state.run)); check();
    for (const [index,state] of states.entries()) {
      assert.equal(state.rows,plan.end); assert.ok(state.seen.every(value=>value===1));
      const slow=plan.slowMs && index===states.length-1;
      assert.ok(state.opensAfterReady>=state.reconnects);
      assert.ok(state.opensAfterReady<=state.reconnects+(slow?state.pauses:0),'unexplained reconnect');
    }
    assert.equal(refreshes,0); assert.equal(discards,0);
    await pool.close();
    assertTransportDisposed(pool);
    process.stdout.write(JSON.stringify({index:plan.index,subscriptions:states.length,start:plan.start,end:plan.end,
      accepted,seconds:(Date.now()-phaseStart)/1000,maximumSessions,
      reconnects:states.reduce((n,s)=>n+s.reconnects,0),pauses:states.reduce((n,s)=>n+s.pauses,0),
      recoveries:states.reduce((n,s)=>n+s.opensAfterReady-s.reconnects,0),
      acknowledgementMs:distribution(acknowledgements),deliveryMs:distribution(delivery),slowDeliveryMs:distribution(slowDelivery),
      exact:true,disposed:true})+'\n');
  } finally {
    timingChannel.unsubscribe(captureTiming);
    stopping=true; for (const state of states) state.consumer?.close();
    await Promise.allSettled(states.map(state=>state.run));
    await observation; await pool.close();
    await write(`request-timing-${plan.index}.json`, { requests: requestStages, transport: transportStages,
      delivery: deliveryStages });
  }
}
main().catch(async error=>{
  await diagnose(error).catch(()=>{});
  const code=typeof error.code==='string' && /^[a-z_]{1,64}$/.test(error.code)?error.code:'soak_failed';
  process.stderr.write(code+'\n');process.exitCode=1;
});
