// History stays a separate read. Only its completed, exact r1 coverage can
// replace live batches; the response's l1 binding prevents cross-restart reuse.
const rawLiveCursorValid = value => typeof value === 'string' && value.length === 88 && /^l1\.[0-9a-f]{32}\.[0-9a-f]{16}\.[0-9a-f]{16}\.[0-3]\.[0-9a-f]{16}$/.test(value);
// Syntax only: the authenticated server owns decryption, source binding and admission.
export const privateLiveCursorValid = value => typeof value === 'string' && value.length === 54 && /^g1l\.[A-Za-z0-9_-]{50}$/.test(value);
export const privateReplayCursorValid = value => typeof value === 'string' && value.length === 5922 && /^g1r\.[A-Za-z0-9_-]{5918}$/.test(value);
const privateLiveReadyValid = value => typeof value === 'string' && value.length === 54 && /^g1i\.[A-Za-z0-9_-]{50}$/.test(value);
export const liveCursorValid = value => rawLiveCursorValid(value) || privateLiveCursorValid(value);
export const liveReadyValid = value => privateLiveReadyValid(value) || (rawLiveCursorValid(value) && value.endsWith('.3.0000000000000000'));

/** Parse once per completed history snapshot; retains at most 256 small ranges.
 * Returned predicate reads no payloads and allocates no message collection.
 * A false result means "not covered", never proof that storage lost the batch.
 */
export function createLiveHistoryCoverage(snapshotCursor, liveIdentity) {
  const invalid = () => { throw new TypeError('Invalid or incompatible history/live coverage'); };
  if (!liveReadyValid(liveIdentity) || !liveIdentity.startsWith('l1.') || typeof snapshotCursor !== 'string' ||
      snapshotCursor.length > 8192 || !/^r1\.[A-Za-z0-9_-]+$/.test(snapshotCursor)) invalid();
  const encoded = snapshotCursor.slice(3);
  let raw;
  try { raw = atob(encoded.replaceAll('-', '+').replaceAll('_', '/')); } catch { invalid(); }
  if (btoa(raw).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '') !== encoded) invalid();
  const bytes = Uint8Array.from(raw, character => character.charCodeAt(0));
  const view = new DataView(bytes.buffer);
  if (bytes.length < 58) invalid();
  const count = view.getUint16(56);
  if (count > 256 || bytes.length !== 58 + 17 * count ||
      view.getBigUint64(16) !== BigInt(`0x${liveIdentity.slice(36, 52)}`)) invalid();
  const ranges = [];
  for (let offset = 58; offset < bytes.length; offset += 17) {
    const pipeline = bytes[offset], first = view.getBigUint64(offset + 1), last = view.getBigUint64(offset + 9);
    const previous = ranges.at(-1);
    if (pipeline > 2 || first > last || (previous &&
        (pipeline < previous.pipeline || (pipeline === previous.pipeline && first <= previous.last + 1n)))) invalid();
    ranges.push({ pipeline, first, last });
  }
  const identity = liveIdentity.slice(0, 70);
  return batchCursor => {
    if (!liveCursorValid(batchCursor) || batchCursor.slice(0, 70) !== identity || batchCursor[70] === '3') invalid();
    const pipeline = Number(batchCursor[70]), sequence = BigInt(`0x${batchCursor.slice(72)}`);
    // Binary search exact intervals; maxima cannot establish coverage of holes.
    let low = 0, high = ranges.length;
    while (low < high) {
      const middle = (low + high) >>> 1, range = ranges[middle];
      if (range.pipeline < pipeline || (range.pipeline === pipeline && range.last < sequence)) low = middle + 1;
      else high = middle;
    }
    const range = ranges[low];
    return range !== undefined && range.pipeline === pipeline && range.first <= sequence && sequence <= range.last;
  };
}
