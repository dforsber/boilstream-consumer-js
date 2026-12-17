// Fragmentable V3 SSE frames for real TLS and browser fixtures.
const identity = 'l1.' + '07'.repeat(16) + '.' + '1'.repeat(16) + '.' + '2'.repeat(16) + '.';
export const marker = n => identity + '0.' + String(n).padStart(16, '0');
export const liveHeaders = { 'content-type': 'text/event-stream', 'x-boilstream-sse-version': '3' };
export const frame = (kind, data, id) => `event: ${kind}\r\n${id ? `id: ${id}\r\n` : ''}data: ${data}\r\n\r\n`;
export const start = schema => frame('live-ready', '{}', identity + '3.' + '0'.repeat(16)) + frame('schema', schema);
export const terminal = frame('refresh-required', '{"reason":"refresh_required"}');
