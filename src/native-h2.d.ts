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
export declare function createHttp2Fetch(options: Http2FetchOptions): {
  /** Fetch subset: string/URL, GET/POST/OPTIONS, Headers, AbortSignal, bytes/string/
   * ReadableStream body. Credentials omitted; redirects rejected; no retries. */
  fetch: typeof globalThis.fetch;
  /** Best effort TLS/H2 setup for one configured HTTPS origin. Sends no HTTP request. */
  preconnect(origin: string): void;
  close(): Promise<void>;
  stats(): Http2TransportStats;
};
