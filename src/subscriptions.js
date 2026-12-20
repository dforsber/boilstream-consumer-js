import { BoilStreamSnapshotConsumer, StreamError } from './snapshot-consumer.js';

const validId = value => typeof value === 'string' && value.length > 0 && value.length <= 256;
function validate(scope, limit) {
  if (scope === null) return;
  if (!scope || !validId(scope.principal) || !Number.isSafeInteger(scope.generation) || scope.generation < 0 ||
      !Array.isArray(scope.topics) || scope.topics.length > limit || !scope.topics.every(validId) ||
      new Set(scope.topics).size !== scope.topics.length) throw new StreamError('invalid_subscriptions');
}
const sameLogin = (a, b) => a !== null && b !== null && a.principal === b.principal && a.generation === b.generation;

/** Pure set difference. Topic identity never depends on display order or visibility. */
export function reconcileSubscriptions(current, desired, limit = 10) {
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1024) throw new StreamError('invalid_subscriptions');
  validate(current, limit); validate(desired, limit);
  const before = current?.topics ?? [], after = desired?.topics ?? [];
  const reusable = sameLogin(current, desired), previous = new Set(before), next = new Set(after);
  return {
    stop: before.filter(topic => !reusable || !next.has(topic)),
    keep: after.filter(topic => reusable && previous.has(topic)),
    start: after.filter(topic => !reusable || !previous.has(topic)),
  };
}

/** Owns membership and cancellation only. SnapshotConsumer owns all retry/commit logic. */
export class BoilStreamSubscriptions {
  #options; #desired = null; #entries = new Map(); #retiring = new Set(); #closed = false; #pumping = false;
  constructor(options) {
    if (typeof options?.subscription !== 'function' ||
        (options.onError !== undefined && typeof options.onError !== 'function') ||
        (options.createConsumer !== undefined && typeof options.createConsumer !== 'function')) {
      throw new StreamError('invalid_subscriptions');
    }
    this.#options = { maxSubscriptions: 10, createConsumer: (url, opts) => new BoilStreamSnapshotConsumer(url, opts), ...options };
    reconcileSubscriptions(null, null, this.#options.maxSubscriptions);
  }
  set(desired) {
    if (this.#closed) throw new StreamError('subscriptions_closed');
    const actions = reconcileSubscriptions(this.#desired, desired, this.#options.maxSubscriptions);
    // Copy caller-owned state before effects; later caller mutations cannot alter membership.
    this.#desired = desired === null ? null : { principal: desired.principal, generation: desired.generation, topics: [...desired.topics] };
    for (const topic of actions.stop) this.#stop(topic);
    this.#pump();
  }
  restart(topic) {
    if (this.#closed) throw new StreamError('subscriptions_closed');
    if (!this.#desired?.topics.includes(topic)) throw new StreamError('subscription_missing');
    this.#stop(topic); this.#pump();
  }
  #stop(topic) {
    const entry = this.#entries.get(topic);
    if (!entry) return;
    this.#entries.delete(topic);
    if (!entry.settled) this.#retiring.add(entry);
    entry.controller.abort(); entry.consumer?.close();
  }
  #pump() {
    if (this.#pumping) return;
    this.#pumping = true;
    try {
      while (!this.#closed && this.#desired) {
        // Reusing a view must wait for its old async application callback to finish.
        // Retiring handles count against the bound, even across login replacement.
        if (this.#retiring.size + [...this.#entries.values()].filter(entry => !entry.settled).length >= this.#options.maxSubscriptions) break;
        const retiringTopics = new Set([...this.#retiring].map(entry => entry.topic));
        const topic = this.#desired.topics.find(topic => !this.#entries.has(topic) && !retiringTopics.has(topic));
        if (topic === undefined) break;
        this.#start(topic);
      }
    } finally { this.#pumping = false; }
  }
  #start(topic) {
    const entry = { topic, controller: new AbortController(), settled: false, consumer: null, run: null };
    const { principal, generation } = this.#desired;
    const ownsEntry = () => !this.#closed && !entry.controller.signal.aborted && this.#entries.get(topic) === entry;
    const isCurrent = () => !entry.settled && ownsEntry();
    const context = Object.freeze({ principal, generation, signal: entry.controller.signal, isCurrent });
    this.#entries.set(topic, entry);
    const report = error => {
      if (ownsEntry()) {
        // Observer errors must not cause another retry or an unhandled rejection.
        try { Promise.resolve(this.#options.onError?.(topic, error, context)).catch(() => {}); } catch {}
      }
    };
    try {
      const { url, options } = this.#options.subscription(topic, context);
      // The factory can synchronously log out or change membership.
      if (!isCurrent()) { entry.settled = true; this.#retiring.delete(entry); return; }
      const guarded = { ...options };
      for (const name of ['getToken', 'getBinding', 'onSnapshotStart', 'onSnapshot', 'onSnapshotComplete',
        'onSnapshotDiscard', 'onTransportLost', 'onLiveStart', 'onBatch', 'onRefreshRequired', 'onSchema']) {
        if (typeof options[name] === 'function') guarded[name] = (...args) => {
          if (!isCurrent()) return undefined;
          return options[name](...args);
        };
      }
      entry.consumer = this.#options.createConsumer(url, guarded);
      entry.run = Promise.resolve(entry.consumer.run()).catch(report).finally(() => {
        entry.settled = true; entry.consumer = null; entry.controller.abort(); this.#retiring.delete(entry); this.#pump();
      });
    } catch (error) {
      entry.settled = true; entry.consumer?.close(); entry.consumer = null;
      report(error); entry.controller.abort(); this.#retiring.delete(entry);
    }
  }
  /** Stops network work immediately; waits for already-running application callbacks. */
  async close() {
    this.#closed = true; this.#desired = null;
    for (const topic of [...this.#entries.keys()]) this.#stop(topic);
    await Promise.all([...this.#retiring].map(entry => entry.run));
  }
}
