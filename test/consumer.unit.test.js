import assert from 'node:assert/strict';
import test from 'node:test';
import * as sdk from 'boilstream-consumer';

test('no URL-token subscription API remains in the public package', () => {
  assert.equal('BoilStreamConsumer' in sdk, false);
});

test('retired or ambiguous endpoints fail before credential acquisition or transport', () => {
  let calls = 0;
  const options = {
    getToken() { calls++; }, fetch() { calls++; }, onRefreshRequired() {},
    onLiveStart() {}, onBatch() {}, onSnapshotStart() {}, onSnapshot() {},
    onSnapshotComplete() {}, onSnapshotDiscard() {},
  };
  for (const Consumer of [sdk.BoilStreamLiveConsumer, sdk.BoilStreamSnapshotConsumer]) {
    for (const path of ['v1', 'v2', 'a'.repeat(64), 'b'.repeat(128), 'v3?token=x', 'snapshot?token=x']) {
      assert.throws(() => new Consumer('https://example.invalid/stream/' + path, options),
        { code: 'invalid_endpoint' });
    }
  }
  assert.equal(calls, 0);
});
