import { trustedOwnerOrigin } from './stream-routing.js';

const decimal = value => typeof value === 'string' && /^[1-9][0-9]{0,18}$/.test(value) &&
  (value.length < 19 || value <= '9223372036854775807');
const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/;

export function decodeHandover(data) {
  if (typeof data !== 'string' || data.length > 4096 || /[^\x20-\x7e]/.test(data)) return;
  let m;
  try { m = JSON.parse(data); } catch { return; }
  if (!m || typeof m.operation !== 'string' || !uuid.test(m.operation) || !decimal(m.attempt) ||
      !decimal(m.generation) || !Number.isInteger(m.ttl_ms) || m.ttl_ms < 1 || m.ttl_ms > 10000 ||
      !['prepare', 'switch', 'cancel'].includes(m.action) ||
      (m.endpoint !== null && (m.action !== 'prepare' || typeof m.endpoint !== 'string'))) return;
  return m;
}

// Construct once per signed-in workspace. Only the underlying HTTPS pool is
// warmed. Discovery results, tokens and permission decisions are never cached.
export class HandoverSession {
  #fetch; #jobs = new Map(); #busy = new Set();
  constructor(fetcher = globalThis.fetch) {
    this.#fetch = fetcher.bind(globalThis);
  }

  observe(m, source, trustedOrigins, token, signal) {
    const key = [m.operation, m.generation, m.attempt].join('/');
    const existing = this.#jobs.get(key);
    if (existing) {
      if (m.action !== 'prepare') existing.abort();
      return;
    }
    if (this.#jobs.size >= 64 || signal.aborted) return;
    const target = trustedOwnerOrigin(m.endpoint, trustedOrigins);
    if (m.action === 'prepare' && (!target || target === source)) return;
    const controller = new AbortController();
    this.#jobs.set(key, controller);
    // Keep a bounded tombstone after completion or cancel. Another reader may
    // be finishing a delayed snapshot from the same move.
    const expiry = setTimeout(() => {
      controller.abort();
      this.#jobs.delete(key);
    }, m.ttl_ms);
    expiry.unref?.();
    if (m.action !== 'prepare' || this.#busy.has(target)) return;
    this.#busy.add(target);
    const abort = () => controller.abort();
    signal.addEventListener('abort', abort, { once: true });
    const deadline = setTimeout(abort, Math.min(1200, m.ttl_ms));
    const start = setTimeout(async () => {
      if (controller.signal.aborted) return;
      try {
        const response = await this.#fetch(target + '/stream/owner', {
          method: 'GET', headers: { Accept: 'application/json', Authorization: 'Bearer ' + token },
          signal: controller.signal, credentials: 'omit', redirect: 'error', cache: 'no-store',
        });
        await response.body?.cancel();
      } catch {
        // Only ordinary discovery and fresh admission decide the next owner.
      } finally { abort(); }
    }, Math.random() * Math.min(100, m.ttl_ms / 2));
    controller.signal.addEventListener('abort', () => {
      this.#busy.delete(target);
      clearTimeout(start);
      clearTimeout(deadline);
      signal.removeEventListener('abort', abort);
    }, { once: true });
  }
}
