import { liveCursorValid, liveReadyValid, privateLiveCursorValid, privateReplayCursorValid } from './live-history.js';
import { HandoverSession, decodeHandover } from './handover.js';
import { DiscoverySeeds } from './recovery.js';
import { createParser } from 'eventsource-parser';
import { decodeArrowIPC, decodeBinaryArrowIPC } from './decoder.js';
import { QUIET_H2, BinaryFrameDecoder, BINARY_CONTENT_TYPE, BINARY_VERSION_HEADER } from './binary-frame.js';
import { ownerRoutingPolicy, trustedOwnerOrigin, decodeOwnerRoute, responseAction, retryDelayMs, reconnectDelayMs } from './stream-routing.js';

/** Stable, redacted errors: never include credentials, response bodies or URLs. */
export class StreamError extends Error {
  constructor(code) {
    super(`BoilStream subscription stopped: ${code}`);
    this.name = 'StreamError';
    this.code = code;
  }
}
// Credential providers opt in only for temporary failures. A denied or
// invalid login must never enter a continuous transport recovery loop.
export class TemporaryCredentialError extends Error {
  constructor() { super("Credential temporarily unavailable"); }
}
class Retry extends Error {
  constructor(unauthorized = false, delay = 0) {
    super('Stream interrupted');
    this.unauthorized = unauthorized;
    this.delay = delay;
  }
}
const fail = code => { throw new StreamError(code); };
const quotaRefusal = code => code === 'producer_context_limit' || code === 'stream_user_limit';

// A permanent slot refusal cannot be cured by retrying the same reader.
// Inspect only a bounded pre-admission reply. No server text escapes.
async function checkQuota(response, controller, timeout) {
  const timer = setTimeout(() => controller.abort(), Math.min(1000, timeout));
  let reason;
  try {
    reason = JSON.parse(await finiteJson(response, controller, timeout, 4096, 'invalid_refusal'));
  } catch {
    // Older servers and intermediaries can return ordinary transient 429s.
    return;
  } finally { clearTimeout(timer); }
  if (reason?.accepted === false && quotaRefusal(reason.code)) fail(reason.code);
}
const rawReplayCursorValid = value => typeof value === 'string' && value.length <= 8192 && /^r1\.[A-Za-z0-9_-]+$/.test(value);
const positive = (value, max) => Number.isSafeInteger(value) && value > 0 && value <= max;
const discardResponse = response => response?.body?.cancel();

/** Await external I/O with cancellation and a deadline; do not race app commits. */
function io(operation, controller, milliseconds, discard) {
  const signal = controller.signal;
  return new Promise((resolve, reject) => {
    if (signal.aborted) { reject(new Retry()); return; }
    let timer, settled = false;
    const finish = (settle, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      signal.removeEventListener('abort', aborted);
      settle(value);
    };
    const aborted = () => finish(reject, new Retry());
    signal.addEventListener('abort', aborted, { once: true });
    if (milliseconds !== null) timer = setTimeout(() => controller.abort(), milliseconds);
    Promise.resolve().then(() => {
      if (signal.aborted) throw new Retry();
      return operation();
    }).then(value => {
      if (settled) {
        // A custom fetch can resolve after cancellation won. It still owns a
        // response body, which must be disposed without reviving the attempt.
        try { Promise.resolve(discard?.(value)).catch(() => {}); } catch {}
      } else finish(resolve, value);
    }, () => finish(reject, new Retry()));
  });
}
async function credential(options, controller, unauthorized) {
  const provide = options.getBinding ?? options.getToken;
  const token = await io(async () => {
    try { return await provide.call(options, { signal: controller.signal, unauthorized }); }
    catch (error) {
      if (error instanceof TemporaryCredentialError) throw error;
      return null;
    }
  }, controller, options.ioTimeoutMs);
  if (token === null) fail('authentication_failed');
  if (options.getBinding) {
    const { connection, session, topic } = token ?? {};
    if (typeof connection?.fetch !== 'function' || typeof session !== 'string' ||
        !/^[a-f0-9]{8}-[a-f0-9]{4}-5[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(session) ||
        !positive(topic, 0xffffffff)) fail('invalid_credential');
    return { connection, session, topic };
  }
  if (typeof token !== 'string' || !/^(?:[A-Fa-f0-9]{64}|[A-Fa-f0-9]{128})$/.test(token)) fail('invalid_credential');
  return token;
}
function delay(milliseconds, signal) {
  return new Promise(resolve => {
    if (signal.aborted) { resolve(); return; }
    const done = () => { clearTimeout(timer); signal.removeEventListener('abort', done); resolve(); };
    const timer = setTimeout(done, milliseconds);
    signal.addEventListener('abort', done, { once: true });
  });
}

/** Bounded finite JSON transport, shared by discovery and coverage. */
async function finiteJson(response, controller, timeout, limit, code) {
  if (response.headers.get('content-type')?.split(';')[0].trim().toLowerCase() !== 'application/json' ||
      !response.body) fail(code);
  const reader = response.body.getReader(), decoder = new TextDecoder('utf-8', { fatal: true });
  let text = '', bytes = 0;
  try {
    for (;;) {
      const { done, value } = await io(() => reader.read(), controller, timeout);
      if (done) break;
      bytes += value.byteLength;
      if (bytes > limit) fail(code);
      try { text += decoder.decode(value, { stream: true }); } catch { fail(code); }
    }
    try { return text + decoder.decode(); } catch { fail(code); }
  } finally { await reader.cancel().catch(() => {}); reader.releaseLock(); }
}

function streamPath(mode) {
  return mode === 'live' ? '/stream/v3' : '/stream/snapshot';
}

/** One reader per subscription. Commit the cursor after application callbacks succeed. */
export class BoilStreamSnapshotConsumer {
  #url; #options; #fetch; #controller = new AbortController();
  #cursor; #schema = null; #running = false; #provisional = false;
  #handover; #admittedOwner;
  #progress = 0; #routing; #coverageCut; #reauthenticateStream = false; #comparing = false;

  constructor(url, options) {
    let endpoint;
    try { endpoint = new URL(url, globalThis.location?.href); } catch { fail('invalid_endpoint'); }
    const loopback = ['localhost', '127.0.0.1', '[::1]'].includes(endpoint.hostname);
    if ((endpoint.protocol !== 'https:' && !(endpoint.protocol === 'http:' && loopback)) ||
        endpoint.pathname !== (streamPath(options?.mode)) || endpoint.username || endpoint.password || endpoint.search || endpoint.hash) {
      fail('invalid_endpoint');
    }
    const bound = options?.getBinding !== undefined;
    if (bound && (options.mode !== 'live' || options.getToken !== undefined ||
        ['initialOwner', 'seeds', 'handover'].some(k => options.ownerRouting?.[k] !== undefined))) fail('invalid_options');
    for (const name of [bound ? 'getBinding' : 'getToken', 'onRefreshRequired', ...(options?.mode === 'live' ? ['onLiveStart','onBatch'] : ['onSnapshotStart', 'onSnapshot', 'onSnapshotComplete', 'onSnapshotDiscard'])]) {
      if (typeof options?.[name] !== 'function') fail('missing_callback');
    }
    this.#options = {
      mode: 'snapshot', format: 'binary', maxArrowBytes: 16 * 1024 * 1024,
      maxRetries: 8, retryMinMs: 500, retryMaxMs: 30000,
      ioTimeoutMs: 30000, maxEventChars: 24 * 1024 * 1024, ...options,
    };
    const o = this.#options;
    if (!['snapshot', 'live'].includes(o.mode)) fail('invalid_mode');
    if (o.snapshotAfter !== undefined) {
      if (o.mode !== 'snapshot' || !privateReplayCursorValid(o.snapshotAfter?.cursor) ||
          typeof o.snapshotAfter.owner !== 'string') fail('invalid_options');
      o.snapshotAfter = { owner: o.snapshotAfter.owner, cursor: o.snapshotAfter.cursor };
    }
    if (!['binary', 'sse'].includes(o.format) || !positive(o.maxArrowBytes, 16 * 1024 * 1024) || o.maxArrowBytes < 16) fail('invalid_limits');
    if (o.serverTiming !== undefined && typeof o.serverTiming !== 'boolean') fail('invalid_limits');
    if (o.getResumeCursor !== undefined) fail('invalid_options');
    if (!Number.isSafeInteger(o.maxRetries) || o.maxRetries < 0 || o.maxRetries > 100 ||
        !positive(o.retryMinMs, 60000) || !positive(o.retryMaxMs, 60000) || o.retryMinMs > o.retryMaxMs ||
        !positive(o.ioTimeoutMs, 300000) || !positive(o.maxEventChars, 24 * 1024 * 1024)) fail('invalid_limits');
    if (o.cursor !== undefined && (o.mode !== 'live' || !liveCursorValid(o.cursor))) fail('invalid_cursor');
    this.#cursor = o.cursor;
    this.#url = endpoint.href;
    if (bound && o.ownerRouting === undefined) o.ownerRouting = { allowedOrigins: [] };
    if (o.ownerRouting !== undefined) {
      this.#routing = ownerRoutingPolicy(endpoint.href, o.ownerRouting);
      if (!this.#routing) fail('invalid_owner_routing');
      const hint = o.ownerRouting.initialOwner;
      if (hint !== undefined) {
        this.#routing.initialOwner = trustedOwnerOrigin(hint, this.#routing.trustedOrigins);
        if (!this.#routing.initialOwner) fail('invalid_owner_routing');
      }
      const seeds = o.ownerRouting.seeds;
      if (seeds !== undefined && !(seeds instanceof DiscoverySeeds)) fail('invalid_owner_routing');
      this.#routing.seeds = seeds;
      this.#handover = o.ownerRouting.handover;
      if (this.#handover !== undefined && !(this.#handover instanceof HandoverSession)) fail('invalid_owner_routing');
    }
    const fetch = options.fetch ?? globalThis.fetch;
    if (typeof fetch !== 'function') fail('fetch_unavailable');
    // Browser fetch is receiver-sensitive; a stored private field otherwise
    // invokes it with this consumer as the receiver (illegal invocation).
    this.#fetch = fetch.bind(globalThis);
  }
  get cursor() { return this.#cursor; }
  get schema() { return this.#schema; }
  close() { this.#controller.abort(); }

  async #callback(name, ...args) {
    try { return await this.#options[name]?.(...args); }
    catch { fail('application_failed'); }
  }
  async #discard() {
    if (!this.#provisional) return;
    this.#provisional = false;
    await this.#callback('onSnapshotDiscard');
  }

  async run() {
    if (this.#running) fail('already_started');
    this.#running = true;
    try {
      await this.#retry(unauthorized => this.#connection(unauthorized),
        () => this.#discard(), () => this.#progress);
    } catch (error) {
      if (error instanceof Retry && this.#controller.signal.aborted) return;
      this.close();
      // Transport exhaustion says nothing about the validity of applied data.
      // Every Retry already discarded provisional staging. A new consumer may
      // resume this cursor only alongside the matching committed application view.
      if (error instanceof StreamError && (error.code === 'retry_exhausted' || quotaRefusal(error.code))) {
        if (this.#cursor === undefined) this.#schema = null;
        throw error;
      }
      // Authority, protocol and application failures invalidate the generation.
      // Never hand the caller a reusable cursor for possibly partial app effects.
      this.#cursor = undefined;
      this.#schema = null;
      try { await this.#discard(); }
      finally { await this.#callback('onRefreshRequired', { reason: 'refresh_required' }); }
      throw error instanceof StreamError ? error : new StreamError('protocol_failed');
    } finally {
      await this.#discard();
    }
  }

  // One retry policy for streaming and finite authenticated operations.
  async #retry(operation, onRetry = async () => {}, progress = () => 0) {
    let failures = 0, unauthorized = false, authFailures = 0;
    while (!this.#controller.signal.aborted) {
      const before = progress();
      try { return await operation(unauthorized); }
      catch (error) {
        if (!(error instanceof Retry) || this.#controller.signal.aborted) throw error;
        await onRetry();
        if (progress() !== before) failures = 0;
        unauthorized = error.unauthorized;
        authFailures = unauthorized ? authFailures + 1 : 0;
        if (authFailures > 1) fail('authentication_failed');
        if (++failures > this.#options.maxRetries) {
          fail(unauthorized ? 'authentication_failed' : 'retry_exhausted');
        }
        const { retryMinMs, retryMaxMs } = this.#options;
        await delay(reconnectDelayMs(retryMinMs, retryMaxMs, failures, error.delay, Math.random()),
          this.#controller.signal);
      }
    }
    throw new Retry();
  }

  /** Authenticated opaque coverage; call before committing a governed snapshot.
   * Does not change the stream cursor or decode private physical coordinates. */
  async compareCoverage(history, live) {
    if (this.#options.getBinding) fail('invalid_options');
    if (!privateReplayCursorValid(history) || !Array.isArray(live) || live.length > 2048) fail('invalid_coverage');
    for (const marker of live) if (!privateLiveCursorValid(marker)) fail('invalid_coverage');
    if (this.#comparing) fail('coverage_in_progress');
    if (this.#controller.signal.aborted) fail('closed');
    // Capture input synchronously so caller mutation cannot change a retry.
    const count = live.length, body = JSON.stringify({ history, live });
    this.#comparing = true;
    // A verified terminal frame identifies the owner for this comparison only.
    // No credential, mutable route or retry state is shared between readers.
    let reuseOwner = this.#coverageCut === history;
    if (reuseOwner) this.#coverageCut = undefined;
    let endpoint = this.#url, reauthenticate = false;
    try {
      return await this.#retry(async unauthorized => {
        const controller = new AbortController();
        const closed = () => controller.abort();
        this.#controller.signal.addEventListener('abort', closed, { once: true });
        if (this.#controller.signal.aborted) controller.abort();
        const o = this.#options, signal = controller.signal;
        const timer = setTimeout(closed, o.ioTimeoutMs);
        let response;
        try {
          const token = await credential(o, controller, unauthorized);
          if (this.#routing && !reauthenticate && !reuseOwner) endpoint = await this.#discover(token, controller);
          reuseOwner = false;
          response = await io(() => this.#fetch(new URL('/stream/coverage', endpoint).href, {
            method: 'POST', headers: { Accept: 'application/json', 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
            body, signal, credentials: 'omit', redirect: 'error', cache: 'no-store',
          }), controller, o.ioTimeoutMs, discardResponse);
          if (response.status === 401) reauthenticate = true;
          else if (response.status === 200 || response.status === 421) reauthenticate = false;
          if (response.status !== 200 || response.redirected) await this.#checkResponse(response, controller);
          const text = await finiteJson(response, controller, o.ioTimeoutMs, 32768, 'invalid_coverage');
          let result;
          try { result = JSON.parse(text); } catch { fail('invalid_coverage'); }
          if (!result || Object.keys(result).length !== 1 || !Array.isArray(result.covered) ||
              result.covered.length !== count || !result.covered.every(value => typeof value === 'boolean')) fail('invalid_coverage');
          return result.covered;
        } finally {
          clearTimeout(timer); controller.abort();
          this.#controller.signal.removeEventListener('abort', closed);
          if (response?.body && !response.body.locked) await response.body.cancel().catch(() => {});
        }
      });
    } catch (error) {
      if (this.#controller.signal.aborted) fail('closed');
      throw error instanceof StreamError ? error : new StreamError('protocol_failed');
    } finally { this.#comparing = false; }
  }

  async #checkResponse(response, controller) {
    if (response.redirected) fail('http_refused');
    switch (responseAction(response.status)) {
      case 'accept':
        return;
      case 'reauthenticate':
        throw new Retry(true);
      case 'retry':
        if (response.status === 429) await checkQuota(response, controller, this.#options.ioTimeoutMs);
        throw new Retry(false, retryDelayMs(
          response.headers.get('x-retry-after-ms'), response.headers.get('retry-after'), Date.now()));
      default: fail('http_refused');
    }
  }

  async #discover(token, controller) {
    const o = this.#options;
    let response;
    const { seeds, trustedOrigins, discoveryUrl } = this.#routing;
    const origin = seeds?.select(trustedOrigins);
    const url = origin ? origin + new URL(discoveryUrl).pathname : discoveryUrl;
    // One finite discovery deadline, including slow/trickled response bodies.
    const timer = setTimeout(() => controller.abort(), seeds && trustedOrigins.size > 1
      ? Math.min(2000, o.ioTimeoutMs) : o.ioTimeoutMs);
    try {
      response = await io(() => this.#fetch(url, {
        method: 'GET', headers: { Accept: 'application/json', Authorization: `Bearer ${token}` },
        signal: controller.signal, credentials: 'omit', redirect: 'error', cache: 'no-store',
      }), controller, o.ioTimeoutMs, discardResponse);
      if (response.status !== 200 || response.redirected) await this.#checkResponse(response, controller);
      const text = await finiteJson(response, controller, o.ioTimeoutMs, 4096, 'invalid_owner_route');
      const endpoint = decodeOwnerRoute(text, this.#routing.trustedOrigins);
      if (!endpoint) fail('invalid_owner_route');
      return endpoint + streamPath(o.mode);
    } catch (error) {
      // One probe per attempt. Never bypass authority or rate instructions.
      if (seeds && error instanceof Retry && !this.#controller.signal.aborted &&
          !error.unauthorized && !error.delay && response?.status !== 429)
        seeds.unavailable(origin, trustedOrigins);
      throw error;
    } finally {
      clearTimeout(timer);
      if (response?.body && !response.body.locked) await response.body.cancel().catch(() => {});
    }
  }

  async #connection(unauthorized) {
    const controller = new AbortController();
    const closed = () => controller.abort();
    this.#controller.signal.addEventListener('abort', closed, { once: true });
    if (this.#controller.signal.aborted) controller.abort();
    let reader, response, admitted = false, completed = false, schemaSignature;
    const signal = controller.signal;
    const o = this.#options;
    const liveMode = o.mode === 'live';
    let retryDelay = 0;
    try {
      const proof = await credential(o, controller, unauthorized);
      const binary = o.format === 'binary';
      const headers = { Accept: binary ? BINARY_CONTENT_TYPE : 'text/event-stream' };
      let fetch = this.#fetch;
      if (o.getBinding) {
        const owner = trustedOwnerOrigin(proof.connection.origin, this.#routing.trustedOrigins);
        if (!owner) fail('invalid_credential');
        this.#url = owner + streamPath(o.mode);
        fetch = proof.connection.fetch;
        headers['x-boilstream-session'] = proof.session;
        headers['x-boilstream-topic'] = String(proof.topic);
      } else {
        headers.Authorization = `Bearer ${proof}`;
        // Retry a 401 on the same authority. Reconnects and misdirection
        // require fresh discovery even if the first attempt used a hint.
        if (this.#routing && !this.#reauthenticateStream) {
          const hint = this.#routing.initialOwner;
          this.#routing.initialOwner = undefined;
          this.#url = hint ? hint + streamPath(o.mode) : await this.#discover(proof, controller);
        }
      }
      const ownerOrigin = new URL(this.#url).origin;
      if (this.#handover && this.#admittedOwner && this.#admittedOwner !== ownerOrigin) {
        this.#cursor = undefined;
        this.#schema = null;
      }
      const after = o.snapshotAfter?.owner === ownerOrigin ? o.snapshotAfter.cursor : undefined;
      if (after) headers['X-BoilStream-Snapshot-After'] = after;
      if (this.#cursor !== undefined) headers['Last-Event-ID'] = this.#cursor;
      if (liveMode && this.#handover) headers['X-BoilStream-Handover'] = '1';
      if (o.serverTiming) headers['X-BoilStream-Timing'] = '1';
      response = await io(() => fetch(this.#url, {
        [QUIET_H2]: liveMode && binary,
        method: 'GET', headers, signal, credentials: 'omit', redirect: 'error', cache: 'no-store',
      }), controller, o.ioTimeoutMs, discardResponse);
      if (response.status === 401) this.#reauthenticateStream = true;
      else if (response.status === 200 || response.status === 421) this.#reauthenticateStream = false;
      if (response.status !== 200 || response.redirected) await this.#checkResponse(response, controller);
      const version = response.headers.get(binary ? BINARY_VERSION_HEADER : 'x-boilstream-sse-version');
      const delta = version === '1-delta' && !!after;
      if ((!delta && version !== (liveMode ? '3' : '1')) ||
          response.headers.get('content-type')?.split(';')[0].trim().toLowerCase() !== (binary ? BINARY_CONTENT_TYPE : 'text/event-stream') || !response.body) fail('protocol_mismatch');
      const historyIdentity = response.headers.get('x-boilstream-live-identity') ?? undefined;
      if (historyIdentity !== undefined && !liveReadyValid(historyIdentity)) fail('invalid_cursor');
      const privateHistory = !liveMode && historyIdentity?.startsWith('g1i.') === true;
      if (delta && !privateHistory) fail('protocol_mismatch');
      // A retry after an interrupted delta must be a complete replacement.
      // No provisional batch is evidence of coverage.
      if (!liveMode) o.snapshotAfter = undefined;
      const cursorValid = liveMode ? liveCursorValid : privateHistory ? privateReplayCursorValid : rawReplayCursorValid;
      const negotiated = liveMode && this.#handover && response.headers.get('x-boilstream-handover') === '1';
      if (liveMode) this.#admittedOwner = ownerOrigin;
      reader = response.body.getReader();
      admitted = true;
      // An in-flight batch may be the first publication on a replacement
      // socket, even when its immediate delivery was the last applied marker.
      // Keep duplicate-frame validation local to this response.
      let deliveredHere = false;
      let stage = liveMode ? 'live-ready' : 'schema', timing, liveIdentity, privateLive = false;
      if (!liveMode && this.#cursor === undefined) {
        this.#provisional = true;
        await this.#callback('onSnapshotStart', { signal: this.#controller.signal, governed: privateHistory,
          ...(delta && { after }) });
      }
      const queue = [];
      let queuedChars = 0;
      const parser = binary ? null : createParser({
        maxBufferSize: o.maxEventChars,
        onError: () => fail('invalid_frame'),
        onRetry: ms => { retryDelay = Math.min(o.retryMaxMs, Math.max(o.retryMinMs, ms)); },
        onEvent: event => {
          queuedChars += event.data.length;
          if (event.data.length > o.maxEventChars || queuedChars > o.maxEventChars + 16384 || queue.length >= 256) fail('event_limit');
          queue.push(event);
        },
      });
      const quiet = liveMode && binary && response[QUIET_H2] === true;
      const decoder = binary ? new BinaryFrameDecoder(o.maxArrowBytes) : new TextDecoder('utf-8', { fatal: true });
      function* events(value) {
        try {
          if (binary) { yield* decoder.feed(value); return; }
          for (let offset = 0; offset < value.length; offset += 16384) {
            parser.feed(decoder.decode(value.subarray(offset, offset + 16384), { stream: true }));
            yield* queue;
            queue.length = 0;
            queuedChars = 0;
          }
        } catch (error) { throw error instanceof StreamError ? error : new StreamError('invalid_frame'); }
      }
      for (;;) {
        if (this.#controller.signal.aborted) return;
        // The first ready marker may precede the first schema by hours.
        // Partial frames, pending timing metadata and setup retain deadlines.
        const idle = quiet && stage !== 'live-ready' && decoder.betweenFrames && !timing;
        const { done, value } = await io(() => reader.read(), controller, idle ? null : o.ioTimeoutMs);
        if (done) throw new Retry(false, retryDelay); // Incomplete frames never commit.
        if (value.byteLength > 32 * 1024 * 1024) fail('event_limit');
        // A generator yields one frame at a time; application callbacks finish
        // before parsing the next frame or asking the network for more bytes.
        for (const event of events(value)) {
            if (this.#controller.signal.aborted) return;
            const { event: kind, id, data } = event;
            if (kind === 'handover') {
              if (!negotiated || timing || id !== undefined ||
                  (stage !== 'live' && stage !== 'schema')) fail('invalid_control');
              const notice = decodeHandover(data);
              if (!notice) fail('invalid_control');
              this.#handover.observe(notice, ownerOrigin, this.#routing.trustedOrigins, proof, signal);
              if (notice.action === 'switch') {
                this.#cursor = undefined;
                this.#schema = null;
                throw new Retry(false, retryDelay);
              }
              continue;
            }
            if (kind === 'refresh-required') {
              // Retention can move between admission and capture. The cut was
              // consumed above. Only a fresh authorized read may replace it.
              if (delta) throw new Retry(false, retryDelay);
              fail('refresh_required');
            }
            if (kind === 'live-ready') {
              if (!liveMode || stage !== 'live-ready' || !liveReadyValid(id) || data !== '{}') fail('invalid_control');
              privateLive = id.startsWith('g1i.');
              if ((privateLive || historyIdentity !== undefined) && historyIdentity !== id) fail('invalid_control');
              liveIdentity = privateLive ? undefined : id.slice(0, 70);
              // Sealed identities have random nonces; only the authenticated server
              // can validate their relationship. Do not compare ciphertext prefixes.
              if (this.#cursor !== undefined && (privateLive
                  ? !privateLiveCursorValid(this.#cursor)
                  : this.#cursor.slice(0, 70) !== liveIdentity)) fail('refresh_required');
              // A quiet tail sends no schema until the first visible batch.
              // Only an installed companion snapshot counts as recovery here.
              let applied = false;
              const through = response.headers.get('x-boilstream-changes-through');
              await this.#callback('onLiveStart', { cursor: id, previousCursor: this.#cursor,
                ...(privateLive && privateReplayCursorValid(through) && { changesThrough: through }),
                ...(this.#routing && { ownerOrigin }),
                historyIncluded: false, signal,
                markSnapshotApplied: () => {
                  if (!applied && !signal.aborted) {
                    applied = true;
                    this.#progress++;
                  }
                } });
              stage = 'schema';
              continue;
            }
            if (kind === 'heartbeat') {
              if (id !== undefined || data !== '') fail('invalid_control');
              continue;
            }
            if (kind === 'timing') {
              if (!liveMode || privateLive || !o.serverTiming || stage !== 'live' || timing || id !== undefined || data.length > 24 * 1024) fail('invalid_timing');
              try { timing = JSON.parse(data); } catch { fail('invalid_timing'); }
              if (timing?.version !== 2 || !cursorValid(timing.cursor) || !Array.isArray(timing.samples) ||
                  timing.samples.length === 0 || timing.samples.length > 64) fail('invalid_timing');
              let end = 0;
              for (const sample of timing.samples) {
                if (!sample || !['row_start', 'rows', 'ingress_to_live_enqueue_us']
                    .every(key => Number.isSafeInteger(sample[key]) && sample[key] >= 0) ||
                    sample.rows === 0 || sample.row_start < end ||
                    !Number.isSafeInteger(sample.row_start + sample.rows)) fail('invalid_timing');
                const phases = sample.pipeline_us;
                if (!Array.isArray(phases) || phases.length !== 4 ||
                    !phases.every(value => Number.isSafeInteger(value) && value >= 0)) fail('invalid_timing');
                const sum = phases.reduce((total, value) => total + value, 0);
                if (!Number.isSafeInteger(sum) || sum > sample.ingress_to_live_enqueue_us ||
                    sample.ingress_to_live_enqueue_us - sum > 3) fail('invalid_timing');
                end = sample.row_start + sample.rows;
              }
              continue;
            }
            if (timing && kind !== 'batch') fail('invalid_timing');
            if (kind === 'snapshot-complete') {
              if (liveMode || stage !== 'snapshot' || !cursorValid(id) || data !== '{}') fail('invalid_snapshot');
              // Free the finite H2 slot before the callback can await coverage.
              void reader.cancel().catch(() => {});
              if (this.#controller.signal.aborted) return;
              if (privateHistory && this.#routing) this.#coverageCut = id;
              try {
                await this.#callback('onSnapshotComplete', id, { signal: this.#controller.signal, liveIdentity: historyIdentity,
                  governed: privateHistory, ...(this.#routing && { ownerOrigin }) });
              } finally { this.#coverageCut = undefined; }
              this.#cursor = id;
              this.#provisional = false;
              completed = true;
              return; // A finite snapshot never upgrades to a tail.
            }
            if (!['schema', 'snapshot', 'batch'].includes(kind)) fail('unknown_event');
            if (kind === 'schema') {
              if (stage !== 'schema' && stage !== 'live') fail('invalid_schema');
              if (id !== (liveMode ? undefined : this.#cursor)) fail('invalid_cursor');
            } else if (kind === 'snapshot') {
              if (stage !== 'snapshot' || id !== undefined) fail('invalid_snapshot');
            } else if (stage !== 'live' || !cursorValid(id) || (id === this.#cursor && (deliveredHere || privateLive)) ||
                (liveMode && (privateLive ? !privateLiveCursorValid(id) : id.slice(0, 70) !== liveIdentity || id[70] === '3'))) fail('invalid_batch');
            let table;
            try { table = (binary ? decodeBinaryArrowIPC : decodeArrowIPC)(data, o.arrowOptions); } catch { fail('invalid_arrow'); }
            if (kind === 'schema') {
              if (table.numRows !== 0) fail('invalid_schema');
              schemaSignature = JSON.stringify(table.schema.fields);
              this.#schema = table.schema;
              await this.#callback('onSchema', table.schema, this.#cursor);
              stage = liveMode ? 'live' : 'snapshot';
            } else {
              if (JSON.stringify(table.schema.fields) !== schemaSignature) fail('schema_mismatch');
              if (kind === 'snapshot') await this.#callback('onSnapshot', table, { signal: this.#controller.signal, arrowIPC: binary ? data : undefined });
              else {
                if (timing && (timing.cursor !== id || timing.samples.some(sample => sample.row_start + sample.rows > table.numRows))) fail('invalid_timing');
                await this.#callback('onBatch', table, id, { signal: this.#controller.signal, serverTiming: timing?.samples, arrowIPC: binary ? data : undefined });
                timing = undefined;
                deliveredHere = true;
                // Repeated overlap is not forward progress for retry accounting.
                if (id !== this.#cursor) this.#progress++;
                this.#cursor = id;
              }
            }
        }
      }
    } finally {
      controller.abort();
      if (admitted && !completed && !this.#controller.signal.aborted) {
        try { Promise.resolve(o.onTransportLost?.()).catch(() => {}); } catch {}
      }
      this.#controller.signal.removeEventListener('abort', closed);
      if (reader) { await reader.cancel().catch(() => {}); reader.releaseLock(); }
      else if (response?.body) await response.body.cancel().catch(() => {});
    }
  }
}

/** Immediate live tail over the same bounded fetch/H2 transport. History is
 * explicitly absent on every connection and can be requested independently. */
export class BoilStreamLiveConsumer extends BoilStreamSnapshotConsumer {
  constructor(url, options) { super(url, { ...options, mode: 'live' }); }
}
