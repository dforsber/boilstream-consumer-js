import { binaryEvent, binaryHeaders } from './binary-wire.js';
// Exercise the live-smoke command and its verified-TLS proxy using a local wire
// fixture. This validates the example harness, not BoilStream native ingestion.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:https';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { tableFromArrays, tableFromIPC, tableToIPC } from 'apache-arrow';

test('live example command preserves v3 headers through a trusted TLS proxy', { timeout: 20000 }, async t => {
  const dir = mkdtempSync(join(tmpdir(), 'sse-example-tls-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const key = join(dir, 'key.pem'), cert = join(dir, 'cert.pem');
  const generated = spawnSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
    '-subj', '/CN=localhost', '-addext', 'subjectAltName=IP:127.0.0.1,DNS:localhost', '-keyout', key, '-out', cert], { encoding: 'utf8' });
  assert.equal(generated.status, 0, generated.stderr);
  const token = 'b'.repeat(64), ingestToken = 'c'.repeat(64);
  const table = tableFromArrays({ value: [11, null, 11] });
  const ipc = value => Buffer.from(tableToIPC(value, 'stream')).toString('base64');
  const identity = 'l1.'+'a'.repeat(32)+'.'+'1'.repeat(16)+'.'+'2'.repeat(16)+'.';
  const event = binaryEvent;
  let stream, authorization, rows;
  const server = createServer({ key: readFileSync(key), cert: readFileSync(cert) }, async (req, res) => {
    if (req.url === '/stream/v3') {
      authorization = req.headers.authorization;
      stream = res;
      res.writeHead(200, { ...binaryHeaders, 'x-boilstream-stream-version':'3' });
      res.write(Buffer.concat([event('live-ready',null,identity+'3.0000000000000000'),event('schema', ipc(table.slice(0,0)))]));
    } else if (req.url === `/ingest/${ingestToken}` && req.method === 'POST') {
      const chunks = []; for await (const chunk of req) chunks.push(chunk);
      rows = tableFromIPC(Buffer.concat(chunks)).numRows;
      res.writeHead(200); res.end('{}');
      stream.write(event('batch', ipc(table), identity+'0.0000000000000001'));
    } else { res.writeHead(404); res.end(); }
  });
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  t.after(async () => { server.closeAllConnections(); await new Promise(resolve => server.close(resolve)); });
  const env = { ...process.env, STREAM_TOKEN: token, INGEST_TOKEN: ingestToken,
    SERVER_URL: `https://127.0.0.1:${server.address().port}`, NODE_EXTRA_CA_CERTS: cert };
  delete env.NODE_TLS_REJECT_UNAUTHORIZED;
  const child = spawn(process.execPath, ['test/browser.test.js'], { env, stdio: ['ignore','pipe','pipe'] });
  t.after(() => { if (child.exitCode === null) child.kill(); });
  let output = ''; for (const pipe of [child.stdout, child.stderr]) pipe.on('data', chunk => output += chunk);
  const [code] = await once(child, 'close');
  assert.equal(code, 0, output);
  assert.equal(authorization, `Bearer ${token}`); assert.equal(rows, 3);
  assert.match(output, /PASS actual v3 browser example/);
  assert.ok(!output.includes(token) && !output.includes(ingestToken));
});
