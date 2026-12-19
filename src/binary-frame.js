import { liveCursorValid, liveReadyValid, privateReplayCursorValid } from './live-history.js';
// Binary v1 envelopes; the Arrow IPC payload is unchanged. Cursor/control
// metadata is separate so the server can share one encoded payload per batch.
// Local capability shared only by the live consumer and native H2 transport.
// Browser fetch ignores symbols. A response header alone cannot relax deadlines.
export const QUIET_H2 = Symbol('boilstream.quietH2');
export const BINARY_CONTENT_TYPE = 'application/vnd.boilstream.arrow-stream';
export const BINARY_VERSION_HEADER = 'x-boilstream-stream-version';
const MAX_ARROW = 16 * 1024 * 1024;
const MAX_CURSOR = 8192;
const MAX_TIMING = 24 * 1024;
const names = ['', 'schema', 'snapshot', 'snapshot-complete', 'batch', 'heartbeat', 'refresh-required', 'timing', 'live-ready', 'handover'];
const padded = size => (size + 7) & ~7;
const text = new TextDecoder('utf-8', { fatal: true });
const fail = () => { throw new Error('Invalid binary stream frame'); };
const cursorValid = value => /^r1\.[A-Za-z0-9_-]+$/.test(value) || privateReplayCursorValid(value) || liveCursorValid(value) || liveReadyValid(value);

function parseHeader(bytes, maxPayload) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (view.getUint32(0) !== 0x42534631 || bytes[5] !== 0 || view.getUint32(12) !== 0) fail();
  const kind = bytes[4], cursor = view.getUint16(6), payload = view.getUint32(8);
  if (!names[kind] || cursor > MAX_CURSOR) fail();
  if (kind === 3 || kind === 4 || kind === 8 ? cursor <= 3 : kind === 1 ? cursor !== 0 && cursor <= 3 : cursor !== 0) fail();
  if ([1, 2, 4].includes(kind) ? payload < 16 || payload > maxPayload
      : kind === 7 ? payload < 1 || payload > MAX_TIMING : kind === 9 ? payload < 1 || payload > 4096 : payload !== 0) fail();
  return { kind, cursor, payload };
}

// Whole contiguous parts remain subarray views. Fragmented parts require one
// bounded assembly allocation, not concatenation for every incoming chunk.
class Part {
  constructor(length) { this.length = length; this.used = 0; this.buffer = null; }
  read(input) {
    const remaining = input.bytes.length - input.offset;
    if (this.used === 0 && remaining >= this.length) {
      const part = input.bytes.subarray(input.offset, input.offset + this.length);
      input.offset += this.length;
      return part;
    }
    const count = Math.min(remaining, this.length - this.used);
    if (count) {
      this.buffer ??= new Uint8Array(this.length);
      this.buffer.set(input.bytes.subarray(input.offset, input.offset + count), this.used);
      this.used += count;
      input.offset += count;
    }
    return this.used === this.length ? this.buffer : null;
  }
}

export class BinaryFrameDecoder {
  #max; #stage = 0; #part = new Part(16); #header; #cursor; #payload;
  constructor(maxPayload = MAX_ARROW) {
    if (!Number.isSafeInteger(maxPayload) || maxPayload < 16 || maxPayload > MAX_ARROW) fail();
    this.#max = maxPayload;
  }
  *feed(bytes) {
    if (!(bytes instanceof Uint8Array) || bytes.byteLength > 32 * 1024 * 1024) fail();
    const input = { bytes, offset: 0 };
    for (;;) {
      const part = this.#part.read(input);
      if (part === null) return;
      if (this.#stage === 0) {
        this.#header = parseHeader(part, this.#max);
        this.#part = new Part(padded(this.#header.cursor));
        this.#stage = 1;
      } else if (this.#stage === 1) {
        if (part.subarray(this.#header.cursor).some(byte => byte !== 0)) fail();
        this.#cursor = this.#header.cursor ? text.decode(part.subarray(0, this.#header.cursor)) : undefined;
        if (this.#cursor !== undefined && !cursorValid(this.#cursor)) fail();
        this.#part = new Part(this.#header.payload);
        this.#stage = 2;
      } else if (this.#stage === 2) {
        this.#payload = part;
        this.#part = new Part(padded(this.#header.payload) - this.#header.payload);
        this.#stage = 3;
      } else {
        if (part.some(byte => byte !== 0)) fail();
        const { kind } = this.#header;
        const data = kind === 7 || kind === 9 ? text.decode(this.#payload)
          : kind === 3 || kind === 8 ? '{}' : kind === 5 || kind === 6 ? '' : this.#payload;
        const event = { event: names[kind], id: this.#cursor, data };
        this.#part = new Part(16);
        this.#stage = 0;
        this.#header = this.#cursor = this.#payload = undefined;
        yield event;
      }
    }
  }
  get betweenFrames() { return this.#stage === 0 && this.#part.used === 0; }
  finish() {
    if (!this.betweenFrames) fail();
  }
}
