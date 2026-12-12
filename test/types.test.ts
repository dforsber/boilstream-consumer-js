import { BoilStreamConsumer, type ReplayCursor, type RefreshRequired } from "boilstream-consumer";
import { EventSource as NodeEventSource } from "eventsource";

const options = {
  onSchema: (_schema: unknown, cursor: ReplayCursor) => { const exact: string = cursor; void exact; },
  onRefreshRequired: (details: RefreshRequired) => { const reason: "refresh_required" = details.reason; void reason; },
};
new BoilStreamConsumer("https://example.invalid", { ...options, EventSource: NodeEventSource });
new BoilStreamConsumer("https://example.invalid", { ...options, EventSource });
new BoilStreamConsumer("https://example.invalid", {
  onBatch(table, cursor) {
    const exact: string = cursor;
    const rows: number = table.numRows;
    // @ts-expect-error Opaque cursor must not be treated as a numeric sequence.
    const numeric: number = cursor;
    void [exact, rows, numeric];
  },
});


import { BoilStreamSnapshotConsumer, StreamError, type SnapshotConsumerOptions } from "boilstream-consumer";
const snapshotOptions: SnapshotConsumerOptions = {
  serverTiming: true,
  format: "binary",
  maxArrowBytes: 1024 * 1024,
  getToken: async ({ signal, unauthorized }) => { void [signal.aborted, unauthorized]; return "a".repeat(64); },
  onSnapshotStart: async ({ signal, governed }) => { const privateView: boolean | undefined = governed; void [signal, privateView]; },
  onSnapshot: async (table, { signal }) => { const rows: number = table.numRows; void [rows, signal]; },
  onSnapshotComplete: async (cursor, { signal }) => { const exact: string = cursor; void [exact, signal]; },
  onSnapshotDiscard: async () => {},
  onBatch: async (table, cursor, { signal, serverTiming }) => {
    const duration: number | undefined = serverTiming?.[0].ingress_to_publication_us;
    const start: number | undefined = serverTiming?.[0].row_start;
    void [table.numRows, cursor, signal, duration, start];
  },
  onRefreshRequired: async ({ reason }) => { const refresh: "refresh_required" = reason; void refresh; },
  onSchema: async (schema, cursor) => { const exact: string | undefined = cursor; void [schema.fields, exact]; },
};
const snapshot = new BoilStreamSnapshotConsumer("https://example.invalid/stream/v2", snapshotOptions);
const running: Promise<void> = snapshot.run();
const committed: string | undefined = snapshot.cursor;
const errorCode: string = new StreamError("protocol_failed").code;
void [running, committed, errorCode];
// @ts-expect-error Snapshot activation and refresh callbacks are required.
new BoilStreamSnapshotConsumer("https://example.invalid/stream/v2", { getToken: () => "a".repeat(64) });

// Routing accepts immutable deployment configuration, never a response-derived allowlist.
const trustedOrigins: readonly string[] = ['https://owner.example'];
const routing: import('../src/index.js').SnapshotConsumerOptions['ownerRouting'] = { allowedOrigins: trustedOrigins };
void routing;

import { createHttp2Fetch } from 'boilstream-consumer/native';
const nativeTransport = createHttp2Fetch({ allowedOrigins: trustedOrigins });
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
    return { url: 'https://owner.example/stream/v2', options: {
      getToken: () => 'a'.repeat(64), onSnapshotStart() {}, onSnapshot() {},
      onSnapshotComplete() {}, onSnapshotDiscard() {}, onBatch() {}, onRefreshRequired() {},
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
  onLiveStart({ historyIncluded, previousCursor }) { const absent: false = historyIncluded; void [absent, previousCursor]; },
  onBatch(_table, _cursor, { serverTiming, arrowIPC }) { const phases = serverTiming?.[0].pipeline_us; const raw: Uint8Array | undefined = arrowIPC; void [phases, raw]; },
  onRefreshRequired() {},
});
live.close();

const coverageClient = new BoilStreamSnapshotConsumer('https://owner.example/stream/v2', {
  getToken: () => 'a'.repeat(64), onSnapshotStart() {}, onSnapshot() {},
  onSnapshotComplete() {}, onSnapshotDiscard() {}, onBatch() {}, onRefreshRequired() {},
});
const privateCoverage: Promise<boolean[]> = coverageClient.compareCoverage('g1r.checkpoint', ['g1l.marker'] as const);
void privateCoverage;

const binaryContext: import('../src/index.js').ArrowBatchContext = { signal: new AbortController().signal };
const originalIPC: Uint8Array | undefined = binaryContext.arrowIPC;
void originalIPC;

const durableResume: import('../src/index.js').SnapshotConsumerOptions['getResumeCursor'] =
  async ({ signal, previousCursor }) => { signal.throwIfAborted(); return previousCursor; };
void durableResume;
// @ts-expect-error Live-only cursors cannot provide a durable replay checkpoint.
const invalidLiveResume: import('../src/index.js').LiveConsumerOptions['getResumeCursor'] = durableResume;
void invalidLiveResume;
