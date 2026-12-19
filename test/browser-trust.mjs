import { mkdirSync, existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFileSync } from 'node:child_process';

const certutil = process.env.SSE_TEST_CERTUTIL || 'certutil';
const run = (command,args) => execFileSync(command,args,{stdio:['ignore','pipe','pipe']});

export async function trustedBrowser(t,name,engine,dir,{cert,ca}) {
  if(name==='chromium') {
    if (process.platform === 'darwin') {
      // macOS Chromium uses the system keychain, not NSS. Pin only the
      // ephemeral fixture key in this process and leave system trust alone.
      const { X509Certificate, createHash } = await import('node:crypto');
      const { readFileSync } = await import('node:fs');
      const key = new X509Certificate(readFileSync(cert)).publicKey.export({ type: 'spki', format: 'der' });
      const pin = createHash('sha256').update(key).digest('base64');
      return engine.launch({ args: ['--ignore-certificate-errors-spki-list=' + pin] });
    }
    // Trust this exact localhost peer, not a CA that could sign other sites.
    // Remove only our unique entry; preserve every existing NSS record.
    const old=join(homedir(),'.pki/nssdb');
    const database=existsSync(old) ? old : join(homedir(),'.local/share/pki/nssdb');
    if(!existsSync(database)){mkdirSync(database,{recursive:true});run(certutil,['-N','--empty-password','-d',`sql:${database}`]);}
    const nickname=`boilstream-h2-${dir.split('/').at(-1)}`;
    run(certutil,['-A','-d',`sql:${database}`,'-n',nickname,'-t','P,,','-i',cert]);
    t.after(()=>run(certutil,['-D','-d',`sql:${database}`,'-n',nickname]));
    return engine.launch();
  }
  if(name==='firefox') {
    const profile=join(dir,'firefox');mkdirSync(profile);
    run(certutil,['-N','--empty-password','-d',`sql:${profile}`]);
    run(certutil,['-A','-d',`sql:${profile}`,'-n','fixture-ca','-t','C,,','-i',ca]);
    return engine.launchPersistentContext(profile,{});
  }
  // Linux WebKit uses GIO's TLS backend. Set its process-local trust database
  // through the public GIO API; no certificate/hostname verification bypass.
  const library=join(dir,'trust.so');
  // Cargo's server cross-library selection is unrelated to the host browser.
  const hostEnvironment = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('PKG_CONFIG_')));
  const flags=execFileSync('pkg-config',['--cflags','--libs','gio-2.0'],
    {env:hostEnvironment,stdio:['ignore','pipe','pipe']}).toString().trim().split(/\s+/);
  run('cc',['-shared','-fPIC',fileURLToPath(new URL('./browser-trust.c',import.meta.url)),'-o',library,...flags]);
  return engine.launch({env:{...process.env,LD_PRELOAD:library,SSE_TEST_CA:ca}});
}

