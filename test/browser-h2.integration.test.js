// Direct browser -> verified TLS/H2. No HTTP proxy and no ignoreHTTPSErrors.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createSecureServer } from 'node:http2';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import { chromium, firefox, webkit } from 'playwright';
import { trustedBrowser } from './browser-trust.mjs';
import { multiplex } from './browser-multiplex.mjs';

const run = (command,args) => execFileSync(command,args,{stdio:['ignore','pipe','pipe']});
function certificate(dir,name) {
  const cert=join(dir,`${name}.pem`),key=join(dir,`${name}.key`),ca=join(dir,`${name}-ca.pem`);
  run('openssl',['req','-x509','-newkey','rsa:2048','-nodes','-days','1','-subj','/CN=localhost',
    '-keyout',`${ca}.key`,'-out',ca]);
  run('openssl',['req','-new','-newkey','rsa:2048','-nodes','-subj','/CN=localhost','-keyout',key,'-out',`${cert}.csr`]);
  writeFileSync(`${cert}.ext`,'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1,DNS:localhost\n');
  run('openssl',['x509','-req','-in',`${cert}.csr`,'-CA',ca,'-CAkey',`${ca}.key`,'-CAcreateserial',
    '-days','1','-sha256','-extfile',`${cert}.ext`,'-out',cert]);
  return {cert,key,ca};
}

function resourcesFor(t) {
  const cleanup = [];
  t.after(async () => {
    const failures = [];
    for (const remove of cleanup.reverse()) try { await remove(); } catch (error) { failures.push(error); }
    if (failures.length) throw new AggregateError(failures, 'browser fixture cleanup failed');
  });
  return { after: remove => cleanup.push(remove) };
}

for(const [name,engine] of Object.entries({chromium,firefox,webkit})) {
  test(`${name}: direct trusted H2 works and untrusted TLS receives no credentials`,{timeout:30000},async t=>{
    const resources = resourcesFor(t);
    const dir=mkdtempSync(join(tmpdir(),'boilstream-browser-h2-'));
    resources.after(()=>rmSync(dir,{recursive:true,force:true}));
    const good=certificate(dir,'good'),bad=certificate(dir,'bad'),sockets=new Set();
    let badRequests=0;
    const app=createServer((_req,res)=>{res.end('<!doctype html><title>H2 fixture</title>');});
    app.listen(0,'127.0.0.1');await once(app,'listening');
    const origin=`http://127.0.0.1:${app.address().port}`;
    const endpoints=[];
    for(const [index,pair] of [good,bad].entries()) {
      const server=createSecureServer({key:readFileSync(pair.key),cert:readFileSync(pair.cert)},(req,res)=>{
        if(index)badRequests++;
        res.setHeader('access-control-allow-origin',origin);
        res.setHeader('access-control-allow-headers','authorization');
        res.setHeader('access-control-allow-methods','GET,POST,OPTIONS');
        if(req.method==='OPTIONS'){res.writeHead(204);res.end();return;}
        res.end(req.httpVersion);
      });
      server.on('session',socket=>{sockets.add(socket);socket.on('error',()=>{});socket.on('close',()=>sockets.delete(socket));});
      server.on('tlsClientError',()=>{});
      server.listen(0,'127.0.0.1');await once(server,'listening');
      endpoints.push(`https://127.0.0.1:${server.address().port}`);
      resources.after(async()=>{for(const socket of sockets)socket.destroy();await new Promise(resolve=>server.close(resolve));});
    }
    resources.after(async()=>{app.closeAllConnections();await new Promise(resolve=>app.close(resolve));});
    const browser=await trustedBrowser(resources,name,engine,dir,good);resources.after(()=>browser.close());
    const page=await browser.newPage();await page.goto(origin);
    const result=await page.evaluate(async endpoints=>{
      const init=()=>({headers:{Authorization:'Bearer '+'a'.repeat(64)},credentials:'omit',redirect:'error',signal:AbortSignal.timeout(5000)});
      const version=await fetch(endpoints[0],init()).then(r=>r.text());
      const untrusted=await fetch(endpoints[1],init()).then(()=>true,()=>false);
      return {version,untrusted};
    },endpoints);
    assert.deepEqual(result,{version:'2.0',untrusted:false});assert.equal(badRequests,0);
  });
  test(`${name}: overlapping H2 topics, ingestion, cancellation and owner recovery`, { timeout: 30000 }, async t => {
    const resources = resourcesFor(t);
    const dir = mkdtempSync(join(tmpdir(), 'boilstream-browser-multiplex-'));
    resources.after(() => rmSync(dir, { recursive: true, force: true }));
    const pair = certificate(dir, 'owner');
    await multiplex(resources, t, name, engine, dir, pair);
  });
}
