import { connect, constants, sensitiveHeaders } from 'node:http2';
import { channel } from 'node:diagnostics_channel';
import { PassThrough } from 'node:stream';
const requestTiming = channel('boilstream.http2.request');
let nextTimingId = 0;
function mark(task, phase, extra = {}) {
  if (!task.timing) return;
  const event = { id: task.timing.id, phase, elapsedMs: performance.now() - task.timing.started, ...extra };
  // Capture timing inline, but never let a subscriber reenter half-finished admission.
  queueMicrotask(() => requestTiming.publish(event));
}
import { canonicalHttpsOrigin, trustedOwnerOrigin } from './stream-routing.js';
import { BINARY_CONTENT_TYPE, QUIET_H2 } from './binary-frame.js';
import { nextRequest } from './native-h2-policy.js';

export class Http2TransportError extends Error {
  constructor(code) { super(`BoilStream HTTP/2 transport: ${code}`); this.name = 'Http2TransportError'; this.code = code; }
}
const failure = code => new Http2TransportError(code);
const abortError = () => new DOMException('HTTP/2 request aborted', 'AbortError');
const cancelReader = reader => { try { reader?.cancel().catch(() => {}); } catch {} };
const defaults = Object.freeze({ maxOrigins: 8, maxStreams: 64, finiteReserve: 1, maxPending: 64,
  maxPendingBytes: 8 * 1024 * 1024, maxBodyBytes: 64 * 1024 * 1024,
  requestTimeoutMs: 10000, idleTimeoutMs: 30000, stallTimeoutMs: 30000 });

/** One pool instance owns one TLS configuration. No redirects or request retries. */
export function createHttp2Fetch(options = {}) {
  if (!options || typeof options !== 'object' || Array.isArray(options)) throw failure('invalid_options');
  const limits = { ...defaults };
  for (const [key, value] of Object.entries(options)) {
    if (key === 'ca' || key === 'allowedOrigins') continue;
    if (!Object.hasOwn(defaults, key) || !Number.isSafeInteger(value) || value <= 0 || value > 1024 * 1024 * 1024) throw failure('invalid_options');
    limits[key] = value;
  }
  if (limits.maxOrigins > 64 || limits.maxStreams > 4096 || limits.finiteReserve >= limits.maxStreams ||
      limits.maxPending > 65536 || limits.requestTimeoutMs > 300000 || limits.stallTimeoutMs > 300000 ||
      limits.idleTimeoutMs > 300000) throw failure('invalid_options');
  if (!Array.isArray(options.allowedOrigins) || options.allowedOrigins.length === 0 || options.allowedOrigins.length > 64) throw failure('invalid_options');
  const trusted = new Set(options.allowedOrigins.map(value => {
    const origin = canonicalHttpsOrigin(value); if (!origin) throw failure('invalid_origin'); return origin;
  }));
  const copyCa = value => {
    if (value === undefined || typeof value === 'string') return value;
    if (value instanceof Uint8Array) return Buffer.from(value);
    if (Array.isArray(value)) return value.map(copyCa);
    throw failure('invalid_options');
  };
  const ca = copyCa(options.ca);
  const origins = new Map(), sessions = new Set();
  const counters = { sessionsCreated: 0, sessionsClosed: 0, streamsCreated: 0,
    streamsReleased: 0, goaways: 0, connectionErrors: 0, refusals: 0, resets: 0, stalledReaders: 0 };
  const refuse = code => { counters.refusals++; return failure(code); };
  let closed = false, pending = 0, pendingBytes = 0;
  const stats = () => {
    let connecting = 0, accepting = 0, draining = 0;
    for (const holder of sessions) {
      if (holder.draining || holder.session.closed || holder.session.destroyed) draining++;
      else if (holder.connected) accepting++;
      else connecting++;
    }
    return { origins: origins.size, sessions: sessions.size, connecting, accepting, draining,
      active: [...origins.values()].reduce((sum, entry) => sum + entry.active, 0),
      pending, counters: { ...counters } };
  };

  function removeQueued(entry, task) {
    if (!entry.queue.delete(task)) return;
    if (!task.longLived) entry.finite.delete(task);
    pending--; pendingBytes -= task.bytes;
  }
  function rejectQueued(entry, error) {
    for (const task of entry.queue) task.cancel(error);
  }
  function idle(entry) {
    clearTimeout(entry.idle);
    if (closed || entry.active || entry.queue.size || origins.get(entry.origin) !== entry) return;
    entry.idle = setTimeout(() => {
      if (entry.active || entry.queue.size) return;
      origins.delete(entry.origin);
      for (const holder of entry.sessions) holder.session.destroy();
    }, limits.idleTimeoutMs);
    entry.idle.unref();
  }
  function newSession(entry) {
    // At most an accepting and a draining connection per origin, and a global
    // cap that also includes idle connections currently being evicted.
    if (entry.sessions.size >= 2 || sessions.size >= limits.maxOrigins * 2) return null;
    let session;
    try {
      session = connect(entry.origin, { ca, rejectUnauthorized: true, maxSessionMemory: 16,
        keepAlive: true, keepAliveInitialDelay: 20000,
        settings: { enablePush: false, initialWindowSize: 65535, maxHeaderListSize: 16384 } });
    } catch { counters.connectionErrors++; rejectQueued(entry, failure('connection_failed')); return null; }
    let resolveClosed;
    const holder = { session, active: 0, live: 0, peerLimit: undefined, connected: false, draining: false,
      tasks: new Set(), closed: new Promise(resolve => { resolveClosed = resolve; }) };
    entry.current = holder; entry.sessions.add(holder); sessions.add(holder);
    counters.sessionsCreated++;
    const timer = setTimeout(() => session.destroy(failure('connection_timeout')), limits.requestTimeoutMs);
    session.on('connect', () => {
      if (!session.encrypted || session.alpnProtocol !== 'h2') { session.destroy(failure('h2_required')); return; }
      holder.connected = true; clearTimeout(timer); holder.ready?.(); pump(entry);
    });
    session.on('remoteSettings', settings => { holder.peerLimit = settings.maxConcurrentStreams; pump(entry); });
    session.on('stream', stream => stream.close(constants.NGHTTP2_CANCEL));
    session.on('goaway', () => {
      if (!holder.draining) counters.goaways++;
      holder.draining = true;
      if (entry.current === holder) entry.current = null;
      // Only self-contained requests may move to another transport. Never
      // transfer a connection-local authority or open a socket for stale work.
      if (holder.bound) {
        for (const task of entry.queue) {
          if (task.bound === holder.bound) task.cancel(failure('connection_retired'));
        }
      }
      pump(entry);
    });
    session.on('error', () => {
      counters.connectionErrors++;
      if (entry.current === holder) rejectQueued(entry, failure('connection_failed'));
      for (const task of holder.tasks) task.cancel(failure('connection_failed'));
    });
    session.on('close', () => {
      counters.sessionsClosed++;
      clearTimeout(timer); sessions.delete(holder); entry.sessions.delete(holder);
      if (entry.current === holder) {
        entry.current = null;
        rejectQueued(entry, failure('connection_closed'));
      }
      holder.ready?.(); resolveClosed();
      if (!closed && origins.get(entry.origin) === entry) { pump(entry); idle(entry); }
    });
    return holder;
  }
  function next(entry, arriving) {
    const holder = entry.current;
    if (!holder?.connected || holder.draining || holder.session.closed || holder.session.destroyed) return;
    return nextRequest(entry, { peerLimit: holder.peerLimit, active: holder.active,
      live: holder.live, originActive: entry.active, originLive: entry.live }, limits, arriving);
  }

  function pump(entry) {
    if (closed || origins.get(entry.origin) !== entry || !entry.queue.size) return;
    if (!entry.current) newSession(entry);
    while (entry.queue.size) {
      const task = next(entry);
      if (!task) return;
      removeQueued(entry, task);
      if (task.bound && task.bound !== entry.current.bound) task.cancel(failure('connection_retired'));
      else start(entry, entry.current, task);
    }
  }

  function start(entry, holder, task) {
    if (task.timing) mark(task, "stream_start", { active: holder.active, peerLimit: holder.peerLimit });
    let stream;
    try { stream = holder.session.request(task.headers, { endStream: task.body === null }); }
    catch { task.cancel(refuse('stream_refused')); return; }
    counters.streamsCreated++;
    if (task.timing) {
      stream.once('finish', () => mark(task, 'upload_finished'));
      stream.once('end', () => mark(task, 'response_end'));
    }
    holder.active++; entry.active++;
    if (task.longLived) { holder.live++; entry.live++; }
    holder.tasks.add(task);
    let transportClosed = false, bodyDone = false, responded = false, failed = false, retired = false, uploadStopped = false;
    let reader, uploadReader, bodyController, stall;
    const retire = () => {
      if (retired || !bodyDone || !transportClosed) return;
      retired = true; clearTimeout(stall); clearTimeout(task.timer);
      counters.streamsReleased++;
      task.signal?.removeEventListener('abort', task.aborted);
      holder.tasks.delete(task); holder.active--; entry.active--;
      if (task.longLived) { holder.live--; entry.live--; }
      if (holder.draining && holder.active === 0) holder.session.close();
      pump(entry); idle(entry);
    };
    const completeBody = () => {
      bodyDone = true; clearTimeout(stall);
      // The peer has stopped the upload: queued writes cannot finish. Once the
      // response is consumed, release the duplex without waiting for them.
      if (uploadStopped) stream.destroy();
      retire();
    };
    const resetStall = () => {
      clearTimeout(stall);
      if (!bodyDone) stall = setTimeout(() => task.cancel(failure('reader_stalled')), limits.stallTimeoutMs);
    };
    task.cancel = error => {
      if (failed || retired) return;
      failed = true;
      counters.resets++;
      if (error?.code === 'reader_stalled') counters.stalledReaders++;
      clearTimeout(task.timer); clearTimeout(stall);
      if (!responded) task.reject(error);
      try { bodyController?.error(error); } catch {}
      cancelReader(reader); cancelReader(uploadReader);
      completeBody();
      stream.close(constants.NGHTTP2_CANCEL);
      stream.destroy();
    };
    stream.on('error', () => task.cancel(failure('stream_failed')));
    stream.on('aborted', () => {
      // A server can complete its response and stop an unfinished request with
      // NO_ERROR. Preserve response-body validation; only stop the upload half.
      if (responded && stream.rstCode === constants.NGHTTP2_NO_ERROR) {
        uploadStopped = true;
        cancelReader(uploadReader);
        // Let Node finish its abort callback before destroying the duplex.
        if (bodyDone) queueMicrotask(() => stream.destroy());
      } else task.cancel(failure('stream_aborted'));
    });
    stream.on('close', () => {
      transportClosed = true;
      if (!responded || stream.rstCode !== constants.NGHTTP2_NO_ERROR) task.cancel(failure('stream_closed'));
      retire();
    });
    stream.on('response', headers => {
      if (failed) return;
      if (task.timing) mark(task, 'response_headers', { status: headers[':status'], serverOperation: headers['x-boilstream-diagnostic-id'] ?? null });
      clearTimeout(task.timer);
      const status = headers[':status'];
      if (status < 200 || status > 599 || (status >= 300 && status < 400) ||
          (headers['content-encoding'] && headers['content-encoding'] !== 'identity')) {
        task.cancel(failure('unsupported_response')); return;
      }
      const resultHeaders = new Headers();
      for (const [name, values] of Object.entries(headers)) {
        if (name.startsWith(':')) continue;
        for (const value of Array.isArray(values) ? values : [values]) resultHeaders.append(name, String(value));
      }
      const quiet = status === 200 && task.headers['x-boilstream-quiet'] === '1' &&
        resultHeaders.get('x-boilstream-quiet') === '1';
      let body = null;
      if (status === 204 || status === 205) {
        stream.resume(); bodyDone = true;
        // A bodyless response still needs END_STREAM. A peer withholding it
        // must not retain an admission credit forever after fetch resolves.
        stall = setTimeout(() => task.cancel(failure('reader_stalled')), limits.stallTimeoutMs);
        retire();
      } else {
        // Node's duplex async iterator can report ERR_STREAM_PREMATURE_CLOSE
        // on a clean finite GET when multiplexed END_STREAM races consumption.
        // Isolate finite replies (including early POST refusals) from the
        // writable half without copying buffers. Genuine resets still cancel
        // the task. Long-lived readers keep the direct backpressured path.
        const readable = task.longLived ? stream : stream.pipe(new PassThrough({ highWaterMark: 16384 }));
        reader = ReadableStream.from(readable).getReader();
        body = new ReadableStream({
          start(controller) { bodyController = controller; resetStall(); },
          async pull(controller) {
            try {
              // A waiting pull is an active consumer. Resume stall accounting
              // as soon as it has data to process, including on quiet streams.
              if (quiet) clearTimeout(stall);
              const result = await reader.read();
              if (failed) return;
              if (result.done) { controller.close(); completeBody(); }
              else { controller.enqueue(result.value); resetStall(); }
            } catch { task.cancel(failure('stream_failed')); }
          },
          cancel() { task.cancel(abortError()); },
        }, { highWaterMark: 0 });
      }
      responded = true;
      const response = new Response(body, { status, headers: resultHeaders });
      if (quiet) response[QUIET_H2] = true;
      task.resolve(response);
    });
    if (task.body !== null) {
      const drain = () => new Promise((resolve, reject) => {
        const cleanup = () => { stream.off('drain', ready); stream.off('close', stopped); stream.off('error', stopped); stream.off('aborted', stopped); };
        const ready = () => { cleanup(); resolve(); };
        const stopped = () => { cleanup(); reject(failure('upload_failed')); };
        stream.once('drain', ready); stream.once('close', stopped); stream.once('error', stopped); stream.once('aborted', stopped);
        if (stream.destroyed) stopped();
      });
      (async () => {
        let bytes = 0;
        const write = async chunk => {
          if (!(chunk instanceof Uint8Array)) throw failure('invalid_body');
          bytes += chunk.byteLength;
          if (bytes > limits.maxBodyBytes) throw failure('body_limit');
          for (let offset = 0; offset < chunk.byteLength; offset += 16384) {
            if (failed || uploadStopped) return;
            if (!stream.write(chunk.subarray(offset, offset + 16384))) await drain();
          }
        };
        if (task.body instanceof ReadableStream) {
          uploadReader = task.body.getReader();
          try { for (;;) { const { done, value } = await uploadReader.read(); if (done || failed || uploadStopped) break; await write(value); } }
          finally { uploadReader.releaseLock(); }
        } else await write(task.body);
        if (!failed && !uploadStopped) stream.end();
      })().catch(() => { if (!uploadStopped) task.cancel(failure('upload_failed')); });
    }
  }

  function entryFor(origin) {
    let entry = origins.get(origin);
    if (!entry) {
      if (origins.size >= limits.maxOrigins) {
        const idleEntry = [...origins.values()].find(value => value.active === 0 && value.queue.size === 0);
        if (!idleEntry) throw refuse('origin_limit');
        clearTimeout(idleEntry.idle); origins.delete(idleEntry.origin);
        for (const holder of idleEntry.sessions) holder.session.destroy();
      }
      if (sessions.size >= limits.maxOrigins * 2) throw refuse('origin_limit');
      entry = { origin, current: null, sessions: new Set(), queue: new Set(), finite: new Set(), active: 0, live: 0, idle: undefined };
      origins.set(origin, entry);
    }
    return entry;
  }

  // Best effort only. Do not send a request, evict another owner, or hold
  // a stream slot while the caller obtains fresh grants.
  function preconnect(value) {
    if (closed) throw failure('pool_closed');
    const origin = trustedOwnerOrigin(value, trusted);
    if (!origin) throw failure('invalid_endpoint');
    if (origins.has(origin) || origins.size >= limits.maxOrigins || sessions.size >= limits.maxOrigins * 2) return;
    const entry = entryFor(origin);
    newSession(entry);
    idle(entry);
  }

  // Stable object identity for exactly one physical connection. The pool
  // holds no user state. Callers can keep per-principal setup in a WeakMap.
  function connection(value) {
    if (closed) throw failure('pool_closed');
    const origin = trustedOwnerOrigin(value, trusted);
    if (!origin) throw failure('invalid_endpoint');
    const entry = entryFor(origin);
    const holder = entry.current ?? newSession(entry);
    if (!holder) { idle(entry); throw refuse('connection_limit'); }
    if (holder.session.closed || holder.session.destroyed || holder.draining) throw failure('connection_retired');
    if (!holder.bound) {
      // Compute once, only when a caller authenticates. This public nonce
      // binds a signed setup proof to direct TLS, never authorizes a request.
      const ready = holder.connected ? undefined : new Promise(resolve => { holder.ready = resolve; });
      let nonce;
      const bound = Object.freeze({
        origin,
        async setupNonce() {
          if (ready) await ready;
          if (closed || entry.current !== holder || holder.draining || holder.session.closed ||
              holder.session.destroyed || !holder.connected) throw failure('connection_retired');
          if (holder.session.socket.getProtocol() !== 'TLSv1.3') throw failure('tls13_required');
          return nonce ??= holder.session.socket.exportKeyingMaterial(
            32, 'EXPORTER-BoilStream-H2-Setup-v1', Buffer.alloc(0)).toString('base64url');
        },
        fetch: (input, init) => request(input, init, bound),
      });
      holder.bound = bound;
      idle(entry);
    }
    return holder.bound;
  }

  async function request(input, init = {}, bound) {
    if (closed) throw failure('pool_closed');
    if (!init || typeof init !== 'object' || Array.isArray(init)) throw failure('unsupported_request');
    if (init.method !== undefined && typeof init.method !== 'string') throw failure('unsupported_method');
    if (typeof input !== 'string' && !(input instanceof URL)) throw failure('unsupported_request');
    let url;
    try { url = new URL(input); } catch { throw failure('invalid_endpoint'); }
    if (url.username || url.password || url.hash || !trustedOwnerOrigin(url.origin, trusted)) throw failure('invalid_endpoint');
    const allowed = new Set(['method', 'headers', 'body', 'signal', 'credentials', 'redirect', 'cache', 'duplex']);
    if (Object.keys(init).some(key => !allowed.has(key)) ||
        (init.credentials !== undefined && init.credentials !== 'omit') ||
        (init.redirect !== undefined && init.redirect !== 'error') ||
        (init.cache !== undefined && init.cache !== 'no-store') ||
        (init.duplex !== undefined && init.duplex !== 'half')) throw failure('unsupported_request');
    const method = (init.method ?? 'GET').toUpperCase();
    if (!['GET', 'POST', 'OPTIONS'].includes(method)) throw failure('unsupported_method');
    const signal = init.signal;
    if (signal?.aborted) throw abortError();
    if (signal && (typeof signal.aborted !== 'boolean' || typeof signal.addEventListener !== 'function')) throw failure('invalid_signal');
    let body = init.body ?? null;
    if (typeof body === 'string') body = new TextEncoder().encode(body);
    else if (body instanceof ArrayBuffer) body = new Uint8Array(body);
    if ((body !== null && method !== 'POST') ||
        (body !== null && !(body instanceof Uint8Array) && !(body instanceof ReadableStream))) throw failure('invalid_body');
    const bytes = body instanceof Uint8Array ? body.byteLength : 0;
    if (bytes > limits.maxBodyBytes) throw failure('body_limit');
    let headers;
    try { headers = new Headers(init.headers); } catch { throw failure('invalid_headers'); }
    for (const name of ['connection', 'host', 'transfer-encoding', 'upgrade', 'keep-alive', 'proxy-connection', 'cookie', 'te']) {
      if (headers.has(name)) throw failure('invalid_headers');
    }
    if (headers.has('accept-encoding') && headers.get('accept-encoding') !== 'identity') throw failure('unsupported_encoding');
    headers.set('accept-encoding', 'identity');
    // Only the SDK frame reader can distinguish quiet time from a partial event.
    if (headers.has('x-boilstream-quiet')) throw failure('invalid_headers');
    if (init[QUIET_H2] && method === 'GET' && url.pathname === '/stream/v3' &&
        headers.get('accept') === BINARY_CONTENT_TYPE) headers.set('x-boilstream-quiet', '1');
    const outgoing = { ':method': method, ':path': url.pathname + url.search, [sensitiveHeaders]: [':path', 'authorization', 'dpop'] };
    let headerBytes = outgoing[':path'].length;
    for (const [key, value] of headers) { if (key.startsWith(':')) throw failure('invalid_headers'); outgoing[key] = value; headerBytes += key.length + value.length; }
    if (headerBytes > 16384) throw failure('header_limit');
    const task = { headers: outgoing, body, bytes, signal, bound,
      longLived: method === 'GET' && (url.pathname === '/stream/v3' || (url.pathname !== '/stream/snapshot' && headers.get('accept') === 'text/event-stream')) };
    let entry = origins.get(url.origin);
    if (bound && (entry?.current?.bound !== bound || entry.current.draining ||
        entry.current.session.closed || entry.current.session.destroyed)) throw failure('connection_retired');
    // Charge only requests that actually wait. A full subscription queue
    // must not consume the finite reserve on this or another ready owner.
    const immediate = entry && next(entry, task) === task;
    if (bytes > limits.maxPendingBytes ||
        (!immediate && (pending >= limits.maxPending || pendingBytes + bytes > limits.maxPendingBytes))) throw refuse('queue_full');
    entry ??= entryFor(url.origin);
    clearTimeout(entry.idle);
    return new Promise((resolve, reject) => {
      task.resolve = resolve; task.reject = reject;
      if (requestTiming.hasSubscribers && method === 'POST') {
        task.timing = { id: ++nextTimingId, started: performance.now() };
        mark(task, 'queued', { connected: Boolean(entry.current?.connected),
          peerLimit: entry.current?.peerLimit ?? null, active: entry.active, pending: entry.queue.size });
      }
      task.cancel = error => {
        removeQueued(entry, task); clearTimeout(task.timer);
        signal?.removeEventListener('abort', task.aborted); reject(error); idle(entry);
      };
      task.aborted = () => task.cancel(abortError());
      signal?.addEventListener('abort', task.aborted, { once: true });
      task.timer = setTimeout(() => task.cancel(failure('request_timeout')), limits.requestTimeoutMs);
      if (immediate) return start(entry, entry.current, task);
      entry.queue.add(task);
      if (!task.longLived) entry.finite.add(task);
      pending++; pendingBytes += bytes;
      pump(entry);
    });
  }
  async function close() {
    closed = true;
    for (const entry of origins.values()) { clearTimeout(entry.idle); rejectQueued(entry, failure('pool_closed')); }
    const remaining = [...sessions];
    for (const holder of remaining) {
      for (const task of [...holder.tasks]) task.cancel(failure('pool_closed'));
      holder.session.destroy();
    }
    await Promise.all(remaining.map(holder => holder.closed));
    origins.clear();
  }
  return Object.freeze({ fetch: (input, init) => request(input, init), connection, preconnect, close, stats });
}
