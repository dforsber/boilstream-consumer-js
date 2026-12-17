import assert from 'node:assert/strict';
import { test } from 'node:test';
import { BoilStreamSubscriptions, reconcileSubscriptions } from '../src/subscriptions.js';

const scope = (topics, principal = 'alice', generation = 1) => ({ principal, generation, topics });
const tick = () => new Promise(resolve => setImmediate(resolve));

test('pure reconciliation keeps joined channels and replaces every login generation', () => {
  const before = Object.freeze({ ...scope(Object.freeze(['one', 'two'])) });
  assert.deepEqual(reconcileSubscriptions(before, scope(['two', 'three'])), {
    stop: ['one'], keep: ['two'], start: ['three'],
  });
  for (const next of [scope(['one'], 'bob'), scope(['one'], 'alice', 2)]) {
    assert.deepEqual(reconcileSubscriptions(before, next), { stop: ['one', 'two'], keep: [], start: ['one'] });
  }
  assert.deepEqual(reconcileSubscriptions(before, null), { stop: ['one', 'two'], keep: [], start: [] });
  assert.deepEqual(reconcileSubscriptions(null, scope(['__proto__', 'a:b'])), { stop: [], keep: [], start: ['__proto__', 'a:b'] });
});

test('invalid desired state is refused atomically, including duplicate and oversized sets', () => {
  for (const invalid of [scope(['a', 'a']), scope(['']), scope([1]), scope(['a'], ''),
    scope(['a'], 'alice', -1), scope(['a'], 'alice', NaN), scope(['a'.repeat(257)]),
    { ...scope(['a']), topics: new Set(['a']) }, scope(['a', 'b'])]) {
    assert.throws(() => reconcileSubscriptions(scope(['a']), invalid, 1), { code: 'invalid_subscriptions' });
  }
  assert.throws(() => reconcileSubscriptions(null, null, 0), { code: 'invalid_subscriptions' });
});

function fixture(maxSubscriptions = 3) {
  const consumers = [], events = [], errors = [], contexts = [];
  const manager = new BoilStreamSubscriptions({
    maxSubscriptions,
    subscription(topic, context) {
      contexts.push(context);
      return { url: 'https://owner.example/stream/snapshot', options: {
        cursor: 'r1.retained', getToken: () => 'a'.repeat(64),
        onSnapshotStart() {}, onSnapshot() {}, onSnapshotComplete() {}, onSnapshotDiscard() {},
        onBatch: (...args) => events.push([topic, ...args]), onRefreshRequired() {},
      } };
    },
    onError: (topic, error) => errors.push([topic, error.code]),
    createConsumer(url, options) {
      const consumer = { url, options, closed: false,
        run() { return new Promise((resolve, reject) => { this.finish = resolve; this.fail = reject; }); },
        close() { this.closed = true; },
      };
      consumers.push(consumer); return consumer;
    },
  });
  return { manager, consumers, events, errors, contexts };
}

test('switching visibility does not reopen; leave stops one; restart waits for callback settlement', async () => {
  const { manager, consumers, events, contexts } = fixture();
  manager.set(scope(['one', 'two']));
  assert.equal(consumers.length, 2);
  manager.set(scope(['two', 'one']));
  assert.equal(consumers.length, 2);
  consumers[0].options.onBatch('data', 'r1.next');
  assert.deepEqual(events, [['one', 'data', 'r1.next']]);
  manager.restart('one');
  assert.equal(consumers[0].closed, true);
  assert.equal(contexts[0].signal.aborted, true);
  consumers[0].options.onBatch('late', 'r1.late');
  assert.equal(events.length, 1);
  assert.equal(consumers.length, 2, 'replacement cannot race an old application commit');
  consumers[0].finish(); await tick();
  assert.equal(consumers.length, 3);
  assert.equal(consumers[2].options.cursor, 'r1.retained');
  manager.set(scope(['one']));
  assert.equal(consumers[1].closed, true);
  assert.equal(consumers[2].closed, false);
  consumers[1].finish(); consumers[2].finish();
  await manager.close();
});

test('logout/account replacement fences callbacks and bounds retiring plus new consumers', async () => {
  const { manager, consumers, contexts, events, errors } = fixture(2);
  manager.set(scope(['one', 'two']));
  manager.set(scope(['one', 'two'], 'bob', 2));
  assert.equal(consumers.length, 2, 'retiring handles still consume the bound');
  assert.ok(contexts.every(context => !context.isCurrent() && context.signal.aborted));
  consumers[0].options.onBatch('old', 'r1.old');
  consumers[0].fail({ code: 'old_error' }); await tick();
  assert.equal(consumers.length, 3);
  assert.equal(contexts[2].principal, 'bob');
  assert.equal(contexts[2].generation, 2);
  assert.deepEqual(events, []); assert.deepEqual(errors, []);
  manager.set(null);
  consumers[1].finish(); consumers[2].finish(); await tick();
  assert.equal(consumers.length, 3, 'logout clears pending desired subscriptions');
  await manager.close();
  assert.throws(() => manager.set(scope(['one'])), { code: 'subscriptions_closed' });
});

test('terminal failure is reported once, never creates a second retry loop', async () => {
  const { manager, consumers, errors, events, contexts } = fixture();
  manager.set(scope(['one']));
  consumers[0].fail({ code: 'retry_exhausted' }); await tick();
  manager.set(scope(['one'])); await tick();
  assert.equal(consumers.length, 1);
  assert.deepEqual(errors, [['one', 'retry_exhausted']]);
  consumers[0].options.onBatch('late','r1.late');
  assert.deepEqual(events,[]); assert.equal(contexts[0].isCurrent(),false);
  manager.restart('one');
  assert.equal(consumers.length, 2);
  consumers[1].finish(); await manager.close();
});

test('invalid set preserves active subscriptions and close waits for current application callback', async () => {
  const { manager, consumers, contexts } = fixture(1);
  manager.set(scope(['one']));
  assert.throws(() => manager.set(scope(['one', 'two'])), { code: 'invalid_subscriptions' });
  assert.equal(consumers[0].closed, false); assert.equal(contexts[0].isCurrent(), true);
  let closed = false;
  const closing = manager.close().then(() => { closed = true; });
  await tick(); assert.equal(closed, false);
  consumers[0].finish(); await closing;
  assert.equal(closed, true);
  await manager.close();
});

test('factory refusal is terminal; reentrant logout cannot start stale consumers', async () => {
  let created = 0, errors = 0;
  const manager = new BoilStreamSubscriptions({
    subscription() { throw new Error('refused'); }, onError() { errors++; },
    createConsumer() { created++; },
  });
  manager.set(scope(['one'])); manager.set(scope(['one']));
  assert.equal(errors,1); assert.equal(created,0); await manager.close();
  const logout = new BoilStreamSubscriptions({
    subscription() { logout.set(null); return {url:'https://owner.example/stream/snapshot',options:{}}; },
    createConsumer() { created++; },
  });
  logout.set(scope(['one','two']));
  assert.equal(created,0); await logout.close();
});

test('membership copies input and async effects use the original login cancellation context', async () => {
  const {manager,consumers,contexts,events}=fixture();
  const desired=scope(['one']);manager.set(desired);desired.topics.push('two');desired.principal='changed';
  assert.equal(consumers.length,1);assert.equal(contexts[0].principal,'alice');
  let release;
  const pending=(async()=>{await new Promise(r=>{release=r;});if(contexts[0].isCurrent())events.push('stale');})();
  manager.set(scope(['one'],'bob',2));
  release();await pending;assert.deepEqual(events,[]);
  consumers[0].finish();await tick();consumers[1].finish();await manager.close();
});
