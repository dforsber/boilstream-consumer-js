// Independent fixture encoder. Arrow fixture strings are base64 only to reuse
// legacy fixture data; the resulting wire contains the original binary IPC.
export const binaryHeaders = {
  'content-type': 'application/vnd.boilstream.arrow-stream',
  'x-boilstream-stream-version': '1',
};
export function binaryEvent(kind, data, cursor = '') {
  const kinds = ['schema','snapshot','snapshot-complete','batch','heartbeat','refresh-required','timing','live-ready','handover'];
  const number = kinds.indexOf(kind) + 1;
  if (!number) throw new Error('Unknown fixture frame');
  const payload = ['schema','snapshot','batch'].includes(kind)
    ? typeof data === 'string' ? Buffer.from(data, 'base64') : Buffer.from(data)
    : ['timing','handover'].includes(kind) ? Buffer.from(data) : Buffer.alloc(0);
  const id = Buffer.from(cursor), pad = size => (size + 7) & ~7;
  const bytes = Buffer.alloc(16 + pad(id.length) + pad(payload.length));
  bytes.write('BSF1'); bytes[4] = number;
  bytes.writeUInt16BE(id.length,6); bytes.writeUInt32BE(payload.length,8);
  id.copy(bytes,16); payload.copy(bytes,16 + pad(id.length));
  return bytes;
}
