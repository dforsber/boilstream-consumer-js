import test from 'node:test';
import assert from 'node:assert/strict';
import { BinaryFrameDecoder } from '../src/binary-frame.js';

// Same exact golden bytes as the Rust codec test. Deliberately independent of
// production encoding, so endian/layout regressions cannot agree by accident.
const golden = Uint8Array.from([
  66,83,70,49,4,0,0,7,0,0,0,16,0,0,0,0,
  114,49,46,116,101,115,116,0,
  0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,
]);

test('all split points preserve one exact frame; contiguous bytes are shared', () => {
  for (let split = 0; split <= golden.length; ++split) {
    const decoder = new BinaryFrameDecoder();
    const frames = [...decoder.feed(golden.subarray(0, split)), ...decoder.feed(golden.subarray(split))];
    decoder.finish();
    assert.equal(frames.length, 1);
    assert.equal(frames[0].event, 'batch');
    assert.equal(frames[0].id, 'r1.test');
    assert.deepEqual(frames[0].data, golden.subarray(24));
  }
  const [frame] = new BinaryFrameDecoder().feed(golden);
  assert.equal(frame.data.buffer, golden.buffer);
  assert.equal(frame.data.byteOffset, golden.byteOffset + 24);
});

test('one-byte chunks and coalesced frames retain boundaries', () => {
  const decoder = new BinaryFrameDecoder();
  const frames = [];
  for (const byte of golden) frames.push(...decoder.feed(Uint8Array.of(byte)));
  frames.push(...decoder.feed(new Uint8Array([...golden, ...golden])));
  decoder.finish();
  assert.equal(frames.length, 3);
  for (const frame of frames) assert.deepEqual(frame.data, golden.subarray(24));
});

test('malformed bounds, flags, kind, cursor, padding and truncation fail closed', () => {
  for (const [index, value] of [[0,0],[4,255],[5,1],[6,255],[8,255],[12,1],[16,120],[23,1]]) {
    const bad = golden.slice(); bad[index] = value;
    assert.throws(() => [...new BinaryFrameDecoder().feed(bad)], `byte ${index}`);
  }
  for (let cut = 1; cut < golden.length; ++cut) {
    const decoder = new BinaryFrameDecoder();
    assert.deepEqual([...decoder.feed(golden.subarray(0, cut))], []);
    assert.throws(() => decoder.finish());
  }
  assert.throws(() => new BinaryFrameDecoder(15));
});
