import { BoilStreamSnapshotConsumer, StreamError, type SnapshotConsumerOptions } from "boilstream-consumer";
const snapshotOptions: SnapshotConsumerOptions = {
  format: "binary",
  maxArrowBytes: 1024 * 1024,
  getToken: async ({ signal, unauthorized }) => { void [signal.aborted, unauthorized]; return "a".repeat(64); },
  onSnapshotStart: async ({ signal, governed }) => { const privateView: boolean | undefined = governed; void [signal, privateView]; },
  onSnapshot: async (table, { signal }) => { const rows: number = table.numRows; void [rows, signal]; },
  onSnapshotComplete: async (cursor, { signal }) => { const exact: string = cursor; void [exact, signal]; },
  onSnapshotDiscard: async () => {},
  onRefreshRequired: async ({ reason }) => { const refresh: "refresh_required" = reason; void refresh; },
  onSchema: async (schema, cursor) => { const exact: string | undefined = cursor; void [schema.fields, exact]; },
};
const snapshot = new BoilStreamSnapshotConsumer("https://example.invalid/stream/snapshot", snapshotOptions);
const running: Promise<void> = snapshot.run();
const committed: string | undefined = snapshot.cursor;
const errorCode: string = new StreamError("protocol_failed").code;
void [running, committed, errorCode];
// @ts-expect-error Snapshot activation and refresh callbacks are required.
new BoilStreamSnapshotConsumer("https://example.invalid/stream/snapshot", { getToken: () => "a".repeat(64) });

// Routing accepts immutable deployment configuration, never a response-derived allowlist.
const trustedOrigins: readonly string[] = ['https://owner.example'];
const routing: import('../src/index.js').SnapshotConsumerOptions['ownerRouting'] = { allowedOrigins: trustedOrigins, initialOwner: trustedOrigins[0] };
void routing;

import { createHttp2Fetch } from 'boilstream-consumer/native';
const nativeTransport = createHttp2Fetch({ allowedOrigins: trustedOrigins });
nativeTransport.preconnect(trustedOrigins[0]);
const nativeFetch: typeof globalThis.fetch = nativeTransport.fetch;
const nativeStats: import('boilstream-consumer/native').Http2TransportStats = nativeTransport.stats();
const drainingSessions: number = nativeStats.draining;
const stalledReaders: number = nativeStats.counters.stalledReaders;
void [drainingSessions, stalledReaders];
void nativeFetch;
void nativeTransport.close();

import { BoilStreamSubscriptions, reconcileSubscriptions } from 'boilstream-consumer';
const subscriptions = new BoilStreamSubscriptions({
  subscription(topic, context) {
    context.isCurrent(); context.signal.throwIfAborted();
    return { url: 'https://owner.example/stream/snapshot', options: {
      getToken: () => 'a'.repeat(64), onSnapshotStart() {}, onSnapshot() {},
      onSnapshotComplete() {}, onSnapshotDiscard() {}, onRefreshRequired() {},
    }};
  },
});
const desired = {principal:'alice',generation:1,topics:['one','two']} as const;
reconcileSubscriptions(null,desired); subscriptions.set(desired); subscriptions.restart('one');
void subscriptions.close();

import { decodeBinaryArrowIPC } from "boilstream-consumer";
const binaryTable: import("@uwdata/flechette").Table = decodeBinaryArrowIPC(new Uint8Array());
void binaryTable;

import { BoilStreamLiveConsumer } from 'boilstream-consumer';
const live = new BoilStreamLiveConsumer('https://owner.example/stream/v3', {
  getToken: () => 'a'.repeat(64),
  serverTiming: true,
  onLiveStart({ historyIncluded, previousCursor, ownerOrigin }) { const absent: false = historyIncluded; const hint: string | undefined = ownerOrigin; void [absent, previousCursor, hint]; },
  onBatch(_table, _cursor, { serverTiming, arrowIPC }) { const phases = serverTiming?.[0].pipeline_us; const raw: Uint8Array | undefined = arrowIPC; void [phases, raw]; },
  onRefreshRequired() {},
});
live.close();

const coverageClient = new BoilStreamSnapshotConsumer('https://owner.example/stream/snapshot', {
  getToken: () => 'a'.repeat(64), onSnapshotStart() {}, onSnapshot() {},
  onSnapshotComplete() {}, onSnapshotDiscard() {}, onRefreshRequired() {},
});
const privateCoverage: Promise<boolean[]> = coverageClient.compareCoverage('g1r.checkpoint', ['g1l.marker'] as const);
void privateCoverage;

const binaryContext: import('../src/index.js').ArrowBatchContext = { signal: new AbortController().signal };
const originalIPC: Uint8Array | undefined = binaryContext.arrowIPC;
void originalIPC;

// @ts-expect-error A finite snapshot cannot resume from a receipt.
const invalidResume: SnapshotConsumerOptions = { ...snapshotOptions, cursor: 'g1r.checkpoint' };
// @ts-expect-error Live subscriptions cannot resume a committed stream.
const invalidLiveResume: import('../src/index.js').LiveConsumerOptions['getResumeCursor'] = () => undefined;
void [invalidResume, invalidLiveResume];

// One transport, independent request promises. Consume each body inside
// its task so a batch larger than the peer's stream limit can progress.
async function concurrentReads(pool: ReturnType<typeof createHttp2Fetch>, urls: readonly string[]) {
  const requests: Promise<string>[] = urls.map(async url => {
    const response = await pool.fetch(url);
    return response.text();
  });
  const result: Promise<string[]> = Promise.all(requests);
  return result;
}
void concurrentReads;

const boundLive = {
  onLiveStart() {}, onBatch() {}, onRefreshRequired() {},
  getBinding: () => ({ connection: nativeTransport.connection(trustedOrigins[0]), session: 'session', topic: 1 }),
};
new BoilStreamLiveConsumer('https://owner.example/stream/v3', boundLive);
// @ts-expect-error Bound subscriptions cannot accept a bearer token.
new BoilStreamLiveConsumer('https://owner.example/stream/v3', { ...boundLive, getToken: () => 'token' });
// @ts-expect-error A bound reader uses its own exact owner, never a discovery hint.
new BoilStreamLiveConsumer('https://owner.example/stream/v3', { ...boundLive, ownerRouting: { allowedOrigins: trustedOrigins, initialOwner: trustedOrigins[0] } });
