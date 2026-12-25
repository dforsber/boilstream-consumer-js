# boilstream-consumer

Real-time Arrow data streaming for browsers and Node.js using binary Arrow or Server-Sent Events (SSE).

Use `BoilStreamLiveConsumer` for immediate updates on `/stream/v3`.
Use `BoilStreamSnapshotConsumer` for a separate, finite read on `/stream/snapshot`.
Both decode Arrow with Flechette. A live subscription starts at admission and
does not replay the disconnected interval.

## Recovery

The root and live exports share the same classes. V3 live delivery and
finite snapshots have independent endpoints and lifetimes. Only unexpected termination of an admitted reader
calls `onTransportLost`. Normal completion and close are silent.

Throw `TemporaryCredentialError` only for transient vending failures. Other
provider errors stop the reader with a redacted authentication failure.
Share one `DiscoverySeeds` per workspace for one discovery probe per attempt.
A negotiated handover keeps the applied cursor across a reconnect to the
same owner and clears it on a switch or move. Long-running readers can
opt into `continuousReader` with a cancellable 15–30 second cooldown after
exhaustion. Never apply this to snapshots or writes.

## Use the matching SDK checkout

Use the same reviewed revision for the SDK and the example. Older releases
with a combined subscription cannot use this server. This change is unpublished.
Use Node.js 22.12 or later and run `npm ci` in this checkout. Applications
can install a locally packed tarball from this revision pending release.

## Run the browser example

```bash
npm run example:browser
```

Open `http://127.0.0.1:8787`, enter your `/stream/v3` endpoint and stream token,
and select **Watch live** or **Fresh snapshot**. Allow that origin in the server's CORS settings;
allow `Authorization` and `Last-Event-ID` and expose `X-Boilstream-SSE-Version`.
The browser must trust the server certificate. The example serves only local
lockfile dependencies; it does not fetch a floating decoder from a CDN.

The [example](examples/browser-test.html) uses the actual SDK. It stages snapshot
rows until completion, commits rows and cursor together, preserves duplicate/NULL
values, and invalidates state on refresh or decode/application failure. **Stop** keeps
the displayed rows. Each new read starts an independent view. Its 10,000-row/one-million-JSON-character limits are demo bounds, not a production store;
use bounded transactional storage such as IndexedDB for a real application.
Tokens stay in memory and Authorization headers, never page URLs or browser storage.
Supply a new token manually when needed; this demo does not implement your login flow.

## Subscribe from Node.js or a browser

```js
import { BoilStreamLiveConsumer } from "boilstream-consumer";

const live = new BoilStreamLiveConsumer("https://host:8443/stream/v3", {
  getToken: () => credentials.streamToken(),
  onLiveStart(info) { history.startInBackground(info); },
  async onBatch(table, marker) { await view.applyByEventId(table, marker); },
  onRefreshRequired() { view.invalidate(); },
});
await live.run();
```

Supply the credential provider and the view and history callbacks. Launch history
without blocking live delivery. Keep its results scoped to the current identity
and generation. Abort both operations on sign-out. Use `live.close()` to stop.
The SDK awaits batch application before recording a marker. A rejected callback
or a malformed batch invalidates that generation. A reconnect always needs an
independent history check, even when the previous marker was accepted.

### `decodeArrowIPC(base64Data)`

Low-level utility: decode a base64-encoded Arrow IPC stream into a flechette `Table`.

```js
import { decodeArrowIPC } from "boilstream-consumer";
const table = decodeArrowIPC(base64String);
```

## Focused tests

```sh
npm ci
npm run test:unit
npm run test:integration
npm audit
```

The TLS tests exercise fragmented delivery, reconnect markers, failed callbacks
and certificate verification. Browser fixtures run the same SDK in Chromium,
Firefox and WebKit. Run `npm test` separately with a configured live server.
TypeScript declarations are included.

## Dependencies

Use `npm ci` for the pinned Flechette decoder and eventsource-parser text parser.
Both clients use Fetch with header credentials and bounded retries. Prefer
binary Arrow to avoid base64 inflation and decoding.

## License

MIT

### Exact Arrow values

The decoder preserves 64-bit integers as `BigInt`, decimals as unscaled integer
coefficients, and timestamps as integers in the Arrow field's declared unit.
Use the schema's decimal scale and timestamp unit/timezone when formatting.
This changes the previous implicit conversion to JavaScript numbers, which can
fail for large integers or lose decimal/timestamp precision. Pass explicit
`arrowOptions` to the consumer (or a second argument to `decodeArrowIPC`) if your
application intentionally wants flechette's number/date conversion options.

`npm run test:browser:fixture` runs the actual local SDK in Chromium, Firefox and
WebKit, using Apache Arrow JS as an independent wire encoder. It checks nullable
duplicates, Unicode, exact int64 values, fragmented events, reconnect and terminal
closure. This local HTTP fixture does not replace the deployed TLS/browser gate.

`npm run test:types` checks this SDK's public types with dependency declaration
checking disabled: flechette 2.7.1 currently declares an untyped `getFactory`
member. Keep that upstream typing limitation visible when upgrading the decoder.


## Finite snapshots

For a complete saved projection, pass `snapshotAfter` with its exact `owner`
origin and sealed `cursor`. The client sends `X-BoilStream-Snapshot-After`
only to that owner. Stage a copy of the saved state **only** when
`onSnapshotStart` returns the exact `after` value (private version `1-delta`).
Apply changes including tombstones, then commit the state and new cut together
on completion. An ordinary v1 response always replaces the saved projection,
including on older servers or incompatible policies. Interrupted deltas are
discarded. The retry requests a full snapshot. Never use a live arrival marker
or an incomplete display page as the base. With owner routing, save the
`ownerOrigin` supplied at completion, since discovery can move a finite read.

`BoilStreamSnapshotConsumer` requires `/stream/snapshot`. Binary Arrow uses
`Accept: application/vnd.boilstream.arrow-stream` and `x-boilstream-stream-version: 1`.
For SSE, use `format: 'sse'` and expect `x-boilstream-sse-version: 1`.
The SDK rejects a mismatched response and never silently downgrades.

Binary frames carry complete Arrow IPC streams plus bounded cursor/control metadata.
The SDK decodes IPC directly with Flechette, without base64. It parses one frame at
a time and awaits application callbacks before consuming further frames. Contiguous
aligned payloads remain byte views; fragmentation or unaligned network views can
require a bounded copy. `decodeBinaryArrowIPC(bytes)` also exposes the decoder.
The default and maximum `maxArrowBytes` is 16MiB; lower it for smaller workloads.

```js
import { BoilStreamSnapshotConsumer } from 'boilstream-consumer';

const snapshot = new BoilStreamSnapshotConsumer('https://owner.example/stream/snapshot', {
  getToken,
  onSnapshotStart: () => store.begin(),
  onSnapshot: table => store.stage(table),
  onSnapshotComplete: receipt => store.commitWithReceipt(receipt),
  onSnapshotDiscard: () => store.discard(),
  onRefreshRequired: () => store.invalidate(),
});
await snapshot.run();
```

The application supplies `store` and `getToken`. Completion ends the read.
Interruption discards the provisional rows and starts a fresh snapshot within
the retry budget. A receipt proves source coverage for the admitted view.
It cannot start a subscription or serve directly as a SQL predicate.

For concurrent updates, subscribe first and start the read when the owner
signals `onLiveStart`. Preserve bounded live updates while reading. Store the
new view and its coverage together. An event committed late can arrive out of
order. Use stable event identities to merge overlap. Neither timestamps nor
the largest batch sequence prove that all earlier events are present.

Defaults: eight consecutive retries without committed progress, jittered backoff
from 500ms to 30s, 30s per token/network read, 16MiB IPC payload, and one binary frame decoded
before each application callback. SSE compatibility permits 24MiB partial event
text and 256 queued events per bounded parser feed. Retry
hints are capped. At the cap jitter adds up to 1s, except with a fixed delay.
Successful application commits reset the retry budget. Protocol,
decode and permanent HTTP failures invalidate state instead of reconnecting.
Both formats require complete modern Arrow IPC streams; malformed base64, missing
stream framing, oversized payloads or absent schema fail closed. This does not
claim exhaustive validation of hostile FlatBuffers internals or every Arrow type.

Run `npm run test:unit`, `npm run test:types`, `npm run test:integration`
and `npm run test:example` for local checks. The browser examples use
Chromium, Firefox and WebKit. Local fixtures do not qualify a deployed cluster.

### Direct owner discovery

Set `ownerRouting: { allowedOrigins: ['https://owner-a.example', 'https://owner-b.example'] }`
on either Fetch client to discover the owner by default. The
constructor URL identifies the trusted discovery seed (`/stream/owner`); its
origin is automatically trusted. Additional entries must be explicit HTTPS origins
from deployment configuration. Omit the option for manually addressed streams.

Discovery and streaming use the same attempt credential and retry budget, omit
cookies, reject redirects, and share the supplied `fetch`. A 421 rediscovers without
invalidating the applied cursor. A 401 permits one credential refresh at the same
endpoint; 403 stops. Discovery bodies are limited to 4 KiB and one I/O deadline.
Cancellation disposes response bodies, including fetch responses that arrive late.
This adds no SSE framing or cursor format and makes no browser TCP-count guarantee.

### Parallel startup and local history

Start the account check, local database open and optional data handshake together.
Node callers can call `transport.preconnect(configuredOrigin)` once per login
while the account check is pending. This best-effort operation sends no HTTP
request or credentials. Pass only a known, trusted HTTPS origin. Close the pool
on logout or a failed login. Browser Fetch controls its own sockets.

After the account service verifies the session, membership and destination,
supply a distinct read grant per topic. Use one `BoilStreamSubscriptions.set`
with both authorized topics or start both readers without awaiting one reader's
`run()` before starting the other. The promise lasts for the subscription.
Use the same fetch transport for directory, selected conversation and writes.
Different owners use separate connections. A POST response and its V3 echo
can arrive in either order. Never replay a write on a network failure.

Set `ownerRouting.initialOwner` from authenticated routing information for
this login and topic. The hint must already be trusted by the deployment.
A malformed or unlisted hint fails before credential acquisition. Omitting
the hint preserves discovery. The first V3 or snapshot GET uses the hint
once. A 401 refresh stays on that owner, a 403 stops, and a 421 returns to
discovery. A later reconnect discovers again. Hints grant no write access.

Inside `onLiveStart`, use `ownerOrigin` as the companion snapshot's
`initialOwner` for the same topic and login. Start history in the background.
The callback's `signal` aborts when this admission ends, including before
reconnect. Check it before publishing an asynchronous page. Verify the current
read scope and coverage before showing cached rows. A local cursor, ready
event or remembered login alone cannot establish that proof. Preserve new
events, edits and deletions while merging a verified page.

V3 still returns `historyIncluded: false`. For governed reads, the first
`compareCoverage` for the exact cut during `onSnapshotComplete` uses that
snapshot's admitted owner with a fresh credential lookup. The finite reader
releases its stream slot first. A failed comparison must not activate staging.
No cross-login route, grant or history cache is maintained by this SDK.

### Native shared HTTP/2 transport

```js
import { createHttp2Fetch } from 'boilstream-consumer/native';

const transport = createHttp2Fetch({ allowedOrigins: ['https://owner.example'] });
// Pass this same transport.fetch to every snapshot consumer and ingestion request.
// Each consumer keeps its own credential, applied view, cursor and cancellation.
// await transport.fetch('https://owner.example/ingest/<token>', { method: 'POST', body: arrowBytes });
// await transport.close() during logout/process shutdown.
```

Each call returns an independent promise. Start finite reads together and
consume the body within each task to release its slot even when the batch
exceeds the peer's stream limit. Use a separate abort signal per request.
HTTP errors resolve with a status. Transport failures reject the promise.

```ts
const requests: Promise<string>[] = reads.map(async ({ url, headers, signal }) => {
  const response = await transport.fetch(url, { headers, signal });
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(String(response.status));
  }
  return response.text();
});
const results = await Promise.allSettled(requests);
```

Use the stream consumers for unbounded responses. Keep their run promises
out of the batch that gates first paint. The transport uses Node's built-in
HTTP/2 implementation. In browsers the SDK uses Fetch. In the TLS fixture,
Chromium and Firefox multiplexed both reads and the write. Linux WebKit
multiplexed the reads and chose a second connection for the POST.

One pool has one immutable TLS configuration and one accepting connection per
canonical origin. GOAWAY may temporarily retain one draining connection beside
its replacement. Credentials never select a pool entry. TLS verification stays
enabled; `ca` selects a private trust store when needed. This native entry has no
HTTP/1 fallback, redirect following, or automatic request replay.

For authorization tied to a single native connection, obtain
`pool.connection(origin)` and use its `fetch` for setup and subsequent
requests. The handle is stable until the accepting connection changes.
Its `setupNonce()` requires direct TLS 1.3 and supplies the public nonce for
a signed BoilStream setup proof without sending an HTTP request. The nonce
confers no rights. Keep authorization per caller. A retired handle refuses
queued and future work. Authenticate on the replacement before new requests.
Never automatically retry a write.

An admitted V3 reader can supply `getBinding({ signal, unauthorized })`.
Return `{ connection, session, topic }` for that caller on each dial. Use
the exact connection where the server admitted the session. The consumer
checks its origin against the endpoint and any configured allowed origins.
It sends only the session and topic selectors on that socket. This option
excludes bearer credentials, discovery and handover. A reconnect obtains
a new binding before opening the stream.

A complete early HTTP response remains readable when the server stops an
unfinished upload with `NO_ERROR`. The upload source is cancelled and released;
truncated responses and error resets still fail. The transport never retries
the request: callers must validate the server's full non-admission contract
before deciding whether a write can be attempted again.

By default each origin retains up to 64 responses and reserves one slot for
finite work such as discovery and ingestion. The pool supports eight origins
and 64 waiting requests. A ready stream can start immediately even when the
waiting queue is full. Older eligible requests go first. Buffered request
bodies are limited to 8 MiB each and 8 MiB total while queued. Stream larger
bodies within the configured upload limit. Queue, connection and response
header setup share a 10-second deadline. Idle sessions and unread bodies
expire after 30 seconds. A slot is released only after the body is consumed
or cancelled and the stream closes.

The native H2 transport negotiates quiet binary V3 delivery with a compatible
live consumer. Both ends must send `x-boilstream-quiet: 1`. After live readiness,
the SDK waits between complete events without a read timer. Setup, incomplete
frames, pending timing metadata and unread bodies retain their deadlines.
Transport keepalives operate per connection. Cancellation and connection loss
still end outstanding reads. Browser fetch, SSE and older servers retain the
existing read deadline and heartbeat behavior.
Peer SETTINGS also apply: a limit of zero admits nothing; one permits finite
requests but cannot accommodate a subscription plus the finite reserve.

The fetch subset accepts string/URL input, GET/POST/OPTIONS, headers, AbortSignal,
and POST strings, byte arrays, ArrayBuffer or byte ReadableStream bodies, up to
64 MiB total. It omits credentials, rejects redirects and unsupported options,
and requests identity encoding. Consume or cancel every response body. Call
`close()` to cancel requests, close sessions and await transport cleanup;
`stats()` returns an independent snapshot without credentials, URLs or labels:
origin/session totals, connecting/accepting/draining sessions, active responses
and pending opens. Draining includes sessions closing after eviction or shutdown.
Pool-lifetime counters track session creation/closure, stream creation/release,
GOAWAY transitions, connection errors, local capacity/dispatch refusals, stream resets
and stalled readers. Resets include explicit cancellation; HTTP error responses
remain ordinary responses. Counters survive `close()`, while all resource gauges
return to zero. Applications can sample these values with their existing metrics
system; the adapter adds no telemetry exporter or retry loop.

Joined topics can share the existing consumer lifecycle through
`BoilStreamSubscriptions`. Its pure `reconcileSubscriptions(current, desired)`
helper returns starts, stops and keeps. `set({principal, generation, topics})`
keeps unchanged subscriptions; visible-tab changes need no transport action.
`set(null)` logs out and `restart(topic)` explicitly restarts a stopped topic.
Return `{url, options}` from `subscription(topic, context)`, closing over that
login's own view and matching applied cursor. The manager uses the same
`BoilStreamSnapshotConsumer`; it does not add retries or persistence.

Changing principal or login generation aborts old consumers and fences future
callbacks. Async callbacks already executing must observe `context.signal` or
check `context.isCurrent()` after awaits before applying effects. A replacement
for the same topic waits for the old callback to finish; retiring consumers still
count against `maxSubscriptions` (default 10). `close()` aborts network work
immediately and waits for callbacks to settle. Terminal errors reach `onError`
once and require explicit restart. Server authorization remains per request.


### Immediate live delivery (`/stream/v3`)

`BoilStreamLiveConsumer` reuses the bounded Fetch transport (and optional native
H2 adapter) but starts receiving before HOT/catalog publication. It requires
`getToken`, `onLiveStart`, `onBatch`, and `onRefreshRequired`; binary Arrow is the
default. Use `mode: 'live'` in `BoilStreamSubscriptions` options to select it through
the existing membership owner.

Every connection calls `onLiveStart({ cursor, previousCursor, historyIncluded: false,
signal, markSnapshotApplied })` before data. This establishes a **new tail**, not gap recovery. Request
any desired SQL/history separately; storage visibility can lag live delivery.
When using a companion history request, call `markSnapshotApplied()` only
after installing its reconciled snapshot for this attempt. This resets
consecutive transport failures even when a quiet topic has yet to send
its first live schema. It cannot advance a cursor or credit a later attempt.

The last applied `l1` cursor guards the router incarnation, topic and original table.
A changed incarnation requires refresh; an old sequence cannot suppress a different
post-crash message. No-WAL live delivery is not a durability acknowledgement.

`onBatch` advances the applied cursor only after its callback succeeds. Interrupted
or failed callbacks do not commit it. Always recover missed history separately.
Do not pass a snapshot receipt to a live consumer. If a batch publishes
after reconnect, the first raw marker can repeat the last applied marker.
The SDK passes this overlap to the replacement view without counting it as
retry progress. Merge it with known events by ID or confirmed coverage.
A repeated marker cannot certify the rows that arrived before it.

Live timing version 2 reports four microsecond phases: ingress to router, payload
preparation, preparation to fanout, and fanout to HTTP event enqueue. These phases
exclude future persistence/catalog work. The callback exposes their sum interval
as `ingress_to_live_enqueue_us`; client/network scheduling remains outside that clock.

Governed v3 streams use opaque `g1i.` ready markers and `g1l.` batch cursors.
The SDK carries them unchanged; only the authenticated server validates their
principal, source and authority binding. Private ready markers must match the
response's `x-boilstream-live-identity` header. They contain random nonces, so
ciphertext equality across connections cannot prove identity or coverage. These
streams never accept physical server timing. Failed application callbacks still
invalidate the cursor, and reconnects still require a separate history read.

Governed snapshots use opaque `g1r.` checkpoints. Both snapshot lifecycle
callbacks receive `context.governed === true`; stage a fresh view and replace it
atomically only after snapshot completion. A time-dependent policy may require a fresh snapshot; the existing
`refresh_required` path clears the obsolete cursor before another view starts.
The SDK rejects mixed raw/private cursors and physical timing in this mode.

For private history, call `await consumer.compareCoverage(snapshotCursor, liveMarkers)`
inside `onSnapshotComplete`, before activating the staged view. It sends one finite
POST to the authenticated owner's `/stream/coverage` API and returns an ordered
boolean for each marker, preserving duplicates. It accepts at most 2048 private live
markers, bounds the JSON response to 32 KiB, and uses the consumer's authentication,
trusted-owner discovery, retry limits, cancellation and deadline. It does not change
the stream acknowledgement. A failed comparison returns no partial answer; leave
staging uncommitted. The local helper below deliberately refuses private markers.

Compare a captured overlay set, then atomically replace the governed snapshot and
reapply uncovered overlays plus any newly arrived overlays. A changed mask or
omitted row must replace old snapshot state; coverage does not prove equal payloads.
A foreign authority/runtime marker requires a fresh view, not a local guess that
it is uncovered. Atomic application reconciliation remains the application's job.

To reconcile a separate finite snapshot with live batches, use
`createLiveHistoryCoverage(snapshotCursor, context.liveIdentity)` inside
`onSnapshotComplete`. It returns `covers(liveBatchCursor)`: replace covered whole
batches with the completed snapshot and retain uncovered live batches. The helper
checks the response's runtime/topic/table binding and exact batch intervals,
including holes; equal row values are never treated as duplicates. It parses at
most 256 ranges once and stores no rows. Keep any application staging bounded.

An absent binding (older servers), incomplete snapshot or different live
incarnation cannot establish overlap coverage. Start a fresh view on a runtime
reset. Arbitrary SQL query results need application-defined keys or full-view
replacement; they do not supply this coverage proof. No history request or merge
blocks live delivery unless the application's own callback waits for it.

## Stream capacity

A structured 429 refusal with `accepted: false` stops the affected reader
with a stable `StreamError.code`. Its last committed view remains valid.
`continuousReader` leaves the decision to reopen to the application.

- `producer_context_limit` means this connection cannot retain another binding.
  Keep healthy streams open. Use a transport with capacity for the new reader.
- `stream_user_limit` applies across connections for the same account on the
  serving node. Release an unneeded subscription before reopening the reader.
  Another connection alone cannot help.

Other 429s use the existing bounded retry policy and server delay hints.
