export interface Http2FetchOptions {
  /** Exact HTTPS deployment origins, never inferred from credentials or DNS. */
  allowedOrigins: readonly string[];
  /** Trusted CA certificates for this pool; omit for Node/system trust. Verification is always enabled. */
  ca?: string | Uint8Array | readonly (string | Uint8Array)[];
  maxOrigins?: number;
  maxStreams?: number;
  finiteReserve?: number;
  maxPending?: number;
  maxPendingBytes?: number;
  maxBodyBytes?: number;
  requestTimeoutMs?: number;
  idleTimeoutMs?: number;
  stallTimeoutMs?: number;
}
export declare class Http2TransportError extends Error { readonly code: string; constructor(code: string); }
export interface Http2TransportStats {
  origins: number;
  sessions: number;
  connecting: number;
  accepting: number;
  draining: number;
  active: number;
  pending: number;
  /** Pool-lifetime counters, retained after close; no origin or credential labels. */
  counters: {
    sessionsCreated: number;
    sessionsClosed: number;
    streamsCreated: number;
    streamsReleased: number;
    goaways: number;
    connectionErrors: number;
    refusals: number;
    resets: number;
    stalledReaders: number;
  };
}
export interface Http2Connection {
  readonly origin: string;
  /** TLS 1.3 connection nonce for a signed BoilStream setup proof only. */
  setupNonce(): Promise<string>;
  /** Same request subset as the pool. Will never dispatch on another socket. */
  readonly fetch: typeof globalThis.fetch;
}
export declare function createHttp2Fetch(options: Http2FetchOptions): {
  /** Fetch subset: string/URL, GET/POST/OPTIONS, Headers, AbortSignal, bytes/string/
   * ReadableStream body. Credentials omitted; redirects rejected; no retries. */
  fetch: typeof globalThis.fetch;
  /** Best effort TLS/H2 setup for one configured HTTPS origin. Sends no HTTP request. */
  preconnect(origin: string): void;
  /** One identity per accepting connection. Re-establish authorization
   * when identity changes. A retained handle does not prevent idle close. */
  connection(origin: string): Http2Connection;
  close(): Promise<void>;
  stats(): Http2TransportStats;
};
