import type { Schema, Table, ExtractionOptions } from "@uwdata/flechette";

/** Opaque server-issued SSE ID. Preserve it verbatim; do not parse or compare it. */
export type ReplayCursor = string;
export interface RefreshRequired {
  reason: "refresh_required";
}
export declare function decodeArrowIPC(base64Data: string, options?: ExtractionOptions): Table;
export declare function decodeBinaryArrowIPC(bytes: Uint8Array, options?: ExtractionOptions): Table;

/** Validated batch input shared with the decoded table. */
export interface ArrowBatchContext {
  signal: AbortSignal;
  /** Original binary IPC view, absent for SSE. Treat as immutable. May be retained
   * after the callback; the SDK does not reuse/mutate its buffer. Charge retained
   * memory to application budgets. No re-encoding or additional payload copy. */
  arrowIPC?: Uint8Array;
}

/** Finite snapshot. Completion ends the read. Retries restart staging. */
export interface SnapshotConsumerOptions {
  mode?: 'snapshot';
  /** Binary Arrow is the default. Select SSE explicitly for text event streams. */
  format?: 'binary' | 'sse';
  /** Maximum binary Arrow payload; defaults to 16 MiB. Checked before buffering. */
  maxArrowBytes?: number;
  /** Discover unless given a first-attempt owner. HTTPS origins are exact, canonical trust entries;
   * the constructor's origin is also trusted. Omit to keep manual endpoint routing. */
  ownerRouting?: {
    allowedOrigins: readonly string[];
    /** Trusted origin from authenticated bootstrap or the same topic's live admission.
     * Only for V3 and finite snapshots. A hint never extends allowedOrigins. */
    initialOwner?: string;
    seeds?: DiscoverySeeds;
    handover?: HandoverSession;
  };
  /** An admitted stream ended unexpectedly. Silent on completion or close. */
  onTransportLost?: () => void;
  getToken: (context: { signal: AbortSignal; unauthorized: boolean }) => string | Promise<string>;
  onSnapshotStart: (context: { signal: AbortSignal; governed?: boolean }) => void | Promise<void>;
  onSnapshot: (table: Table, context: ArrowBatchContext) => void | Promise<void>;
  /** Atomically activate the staged state and persist this cursor. */
  onSnapshotComplete: (cursor: ReplayCursor, context: { signal: AbortSignal; liveIdentity?: LiveCursor; governed?: boolean }) => void | Promise<void>;
  onSnapshotDiscard: () => void | Promise<void>;
  /** Invalidate on authority/protocol/application failure, not transport retry exhaustion. */
  onRefreshRequired: (details: RefreshRequired) => void | Promise<void>;
  onSchema?: (schema: Schema, cursor: ReplayCursor | undefined) => void | Promise<void>;
  arrowOptions?: ExtractionOptions;
  fetch?: typeof globalThis.fetch;
  maxRetries?: number;
  retryMinMs?: number;
  /** Caps the base wait. A capped server hint adds up to 1s of jitter unless min equals max. */
  retryMaxMs?: number;
  ioTimeoutMs?: number;
  maxEventChars?: number;
}
/** Exact live batch identity, scoped to one router incarnation; not replay coverage. */
export type LiveCursor = string;
export interface LiveServerTimingSample {
  row_start: number;
  rows: number;
  ingress_to_live_enqueue_us: number;
  /** ingress->router, preparation, preparation->fanout, fanout->HTTP event enqueue. */
  pipeline_us: [number, number, number, number];
}
export type LiveConsumerOptions = LiveCallbacks & (
  | (Pick<SnapshotConsumerOptions, 'getToken' | 'ownerRouting'> & { getBinding?: never })
  | {
      /** V3 only. Resolve the current approved connection again on each dial.
       * The session selector is valid only on that physical connection. */
      getBinding(context: { signal: AbortSignal; unauthorized: boolean }): LiveBinding | Promise<LiveBinding>;
      getToken?: never;
      ownerRouting?: { allowedOrigins: readonly string[]; initialOwner?: never; seeds?: never; handover?: never };
    }
);
export interface LiveBinding {
  connection: import('./native-h2.js').Http2Connection;
  session: string;
  topic: number;
}
interface LiveCallbacks extends Omit<SnapshotConsumerOptions, 'getToken' | 'ownerRouting' |
  'mode' | 'onSnapshotStart' | 'onSnapshot' | 'onSnapshotComplete' | 'onSnapshotDiscard'> {
  mode?: 'live';
  cursor?: LiveCursor;
  serverTiming?: boolean;
  /** Called on every new tail before batches. No missed interval is replayed.
   * Start any desired history request independently; do not assume storage visibility. */
  onLiveStart(details: { cursor: LiveCursor; previousCursor: LiveCursor | undefined;
    historyIncluded: false;
    /** Ends with this admission, including before a reconnect. Guard background cache work with it. */
    signal: AbortSignal;
    /** Admitted origin when using ownerRouting. May seed this admission's companion snapshot. */
    ownerOrigin?: string;
    /** Report a successfully installed companion snapshot for this tail attempt.
     * Resets consecutive transport failures even on a quiet topic.
     * Does not advance a cursor. Calls after disconnect have no effect. */
    markSnapshotApplied?: () => void }): void | Promise<void>;
  /** The first raw batch after reconnect can repeat the previous cursor.
   * Merge overlap with the new view using event IDs or confirmed coverage. */
  onBatch(table: Table, cursor: LiveCursor, context: ArrowBatchContext & {
    serverTiming?: LiveServerTimingSample[] }): void | Promise<void>;
}
export declare class BoilStreamLiveConsumer {
  constructor(url: string, options: LiveConsumerOptions);
  get cursor(): LiveCursor | undefined;
  get schema(): Schema | null;
  run(): Promise<void>;
  close(): void;
}
/** Opt-in live measurements on one server clock; absent for historical replay. */
export interface ServerTimingSample {
  row_start: number;
  rows: number;
  ingress_to_publication_us: number;
  publication_to_enqueue_us: number;
  /** Optional nine-part partition; order is documented under live server timing. */
  pipeline_us?: [number, number, number, number, number, number, number, number, number];
}

export interface LegacyConsumerOptions extends Omit<SnapshotConsumerOptions, 'mode'> {
  mode: 'legacy';
  cursor?: ReplayCursor;
  serverTiming?: boolean;
  onBatch(table: Table, cursor: ReplayCursor, context: ArrowBatchContext & {
    serverTiming?: ServerTimingSample[] }): void | Promise<void>;
}
export type SubscriptionOptions = LegacyConsumerOptions | SnapshotConsumerOptions | (LiveConsumerOptions & { mode: 'live' });

export declare class TemporaryCredentialError extends Error { constructor(); }
export declare class StreamError extends Error {
  readonly code: string;
  constructor(code: string);
}
export declare class BoilStreamSnapshotConsumer {
  constructor(url: string, options: SubscriptionOptions);
  get cursor(): ReplayCursor | undefined;
  get schema(): Schema | null;
  /** Compare at most 2048 private live markers against a completed private snapshot.
   * Preserves order/duplicates. Uses the same authentication, routing and lifetime.
   * Failure returns no partial answer; this never changes the applied stream cursor. */
  compareCoverage(history: ReplayCursor, live: readonly LiveCursor[]): Promise<boolean[]>;
  /** Single use. retry_exhausted preserves the cursor and matching committed view for a new consumer. */
  run(): Promise<void>;
  /** Aborts network I/O; run waits for the current application callback to settle. */
  close(): void;
}

export interface SubscriptionScope {
  principal: string;
  /** Change on each login, including re-login as the same principal. */
  generation: number;
  topics: readonly string[];
}
export interface SubscriptionContext {
  readonly principal: string;
  readonly generation: number;
  readonly signal: AbortSignal;
  /** Async callbacks must check this after awaits before applying effects. */
  isCurrent(): boolean;
}
export declare function reconcileSubscriptions(current: SubscriptionScope | null, desired: SubscriptionScope | null,
  limit?: number): { stop: string[]; keep: string[]; start: string[] };
export declare class BoilStreamSubscriptions {
  constructor(options: {
    maxSubscriptions?: number;
    /** Return options closing over this login's own topic view and matching cursor. */
    subscription(topic: string, context: SubscriptionContext): { url: string; options: SubscriptionOptions };
    onError?(topic: string, error: unknown, context: SubscriptionContext): void;
    /** Lifecycle seam for deterministic tests; production defaults to SnapshotConsumer. */
    createConsumer?(url: string, options: SubscriptionOptions): { run(): Promise<void>; close(): void };
  });
  /** Null logs out. Invalid input leaves existing subscriptions untouched. */
  set(scope: SubscriptionScope | null): void;
  /** Explicitly resume one stopped consumer with its current view/cursor. */
  restart(topic: string): void;
  close(): Promise<void>;
}

/** Build a predicate from a completed snapshot's cursor and server-issued
 * context.liveIdentity. Throws on missing/malformed/cross-incarnation identities.
 * Replace snapshot-covered whole batches, preserving uncovered live batches.
 * Does not store messages, fetch history, or promise replay of disconnected gaps. */
export declare function createLiveHistoryCoverage(snapshotCursor: ReplayCursor, liveIdentity: LiveCursor): (batchCursor: LiveCursor) => boolean;

/** One shared instance per workspace, without tokens or owner decisions. */
export declare class HandoverSession {
  private readonly workspace: never;
  constructor(fetcher?: typeof fetch);
}
export declare class DiscoverySeeds { private readonly _seeds: never; }
type RunningReader = { run(): Promise<void>; close(): void };
export declare function continuousReader(open: () => RunningReader, policy?: {
  onExhausted?: () => void; allowRefresh?: () => boolean;
}): RunningReader;
