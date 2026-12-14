# boilstream-consumer

Real-time Arrow data streaming for browsers and Node.js via Server-Sent Events (SSE).

Use `BoilStreamSnapshotConsumer` for the **SSE v2 preview**: an initial Arrow
snapshot, live batches, and reconnects from the last application-committed opaque
cursor. `BoilStreamConsumer` remains available for the legacy live-only endpoint.
Both use the pinned [flechette](https://github.com/uwdata/flechette) Arrow decoder.

## Install the GitHub preview

The compatible client version is **0.2.0**. Install the annotated GitHub release
explicitly. The older npm 0.1.0 package is incompatible with the current cursor
protocol; it must not be used with this server.

```bash
npm install 'github:dforsber/boilstream-consumer-js#v0.2.0'
```

Use Node.js 22.12 or later. For browsers, import the package through your bundler.
Start with the [v2 snapshot client](#experimental-snapshot-client-sse-v2) below;
its callbacks must stage, activate and commit application state with each cursor.

## Run the browser example

```bash
git clone https://github.com/dforsber/boilstream-consumer-js.git
cd boilstream-consumer-js
npm ci
npm run example:browser
```

Open `http://127.0.0.1:8787`, enter your `/stream/v2` endpoint and stream token,
and select **Fresh snapshot**. Allow that origin in the server's CORS settings;
allow `Authorization` and `Last-Event-ID` and expose `X-Boilstream-SSE-Version`.
The browser must trust the server certificate. The example serves only local
lockfile dependencies; it does not fetch a floating decoder from a CDN.

The [example](examples/browser-test.html) uses the actual SDK. It stages snapshot
rows until completion, commits rows and cursor together, preserves duplicate/NULL
values, and invalidates state on refresh or decode/application failure. **Stop**
retains state for **Resume retained state** on the same endpoint. Reloading loses
both state and cursor. Its 10,000-row/one-million-JSON-character limits are demo bounds, not a production store;
use bounded transactional storage such as IndexedDB for a real application.
Tokens stay in memory and Authorization headers, never page URLs or browser storage.
Supply a new token manually when needed; this demo does not implement your login flow.

## Legacy live-only examples

These examples use `/stream/{token}` and do not supply existing snapshot rows.
EventSource callbacks must be synchronous; use v2 for awaited application commits.

### Node.js

```js
import { BoilStreamConsumer } from "boilstream-consumer";
import { EventSource } from "eventsource";

const consumer = new BoilStreamConsumer("https://host:8443/stream/<token>", {
  onSchema: (schema, cursor) => console.log("Ready:", cursor, schema.fields.map(f => f.name)),
  onBatch: (table, cursor) => console.log(`Cursor ${cursor}: ${table.numRows} rows`),
  onError: (err) => console.error(err),
  onRefreshRequired: ({ reason }) => console.log("Refresh the snapshot:", reason),
  EventSource, // required in Node.js
});

// Later: disconnect
consumer.close();
```

### Browser

```js
import { BoilStreamConsumer } from "boilstream-consumer";

const consumer = new BoilStreamConsumer("https://host:8443/stream/<token>", {
  onSchema: (schema, cursor) => console.log("Ready:", cursor, schema.fields.map(f => f.name)),
  onBatch: (table, cursor) => console.log(`Cursor ${cursor}: ${table.numRows} rows`),
  onError: (err) => console.error(err),
  onRefreshRequired: ({ reason }) => console.log("Refresh the snapshot:", reason),
  // Native EventSource is used automatically in browsers
});
```

The browser demo above uses v2; these EventSource snippets are legacy only.

## API

### `new BoilStreamConsumer(url, options)`

| Parameter | Type | Description |
|-----------|------|-------------|
| `url` | `string` | SSE endpoint URL (`https://host/stream/<token>`) |
| `options.onSchema` | `Function` | Called with `(Schema, cursor: string)` on schema/readiness events |
| `options.onBatch` | `Function` | Called with `(Table, cursor: string)` on complete batch events |
| `options.onHeartbeat` | `Function` | Called on heartbeat events |
| `options.onError` | `Function` | Called with connection, decode, malformed-control or callback errors; decode errors close the stream |
| `options.onRefreshRequired` | `Function` | Called with `{ reason: "refresh_required" }` after the stream closes |
| `options.EventSource` | `class` | EventSource implementation (required in Node.js) |

### `consumer.schema`

Current schema (`null` until first schema event).

### `consumer.close()`

Disconnect from the SSE stream.

### `decodeArrowIPC(base64Data)`

Low-level utility: decode a base64-encoded Arrow IPC stream into a flechette `Table`.

```js
import { decodeArrowIPC } from "boilstream-consumer";
const table = decodeArrowIPC(base64String);
```

## SSE Event Types

| Event | Data | Description |
|-------|------|-------------|
| `schema` | Base64 Arrow IPC | Table schema (sent on connect and schema changes) |
| `batch` | Base64 Arrow IPC | Complete logical batch with opaque `lastEventId` for resume |
| `heartbeat` | empty | Keep-alive signal |
| `refresh-required` | `{"reason":"refresh_required"}` | Terminal; no new ID; SDK closes before invoking callbacks |

## Cursor and refresh behavior

`onSchema(schema, cursor)` exposes the initial snapshot baseline; `onBatch(table, cursor)` exposes the cursor for the complete decoded batch. IDs such as `r1.…` are versioned, opaque strings, not sequence numbers. Never use `Number`, compare their order, or manufacture a successor. The SDK preserves the EventSource ID exactly, including an empty string if an event has no ID. Existing one-argument schema callbacks continue to work; applications that expected a numeric second argument to `onBatch` must update it to a string.

On `refresh-required`, the SDK closes **before** parsing or invoking application code, even if the control body is malformed or the callback throws. `onRefreshRequired` still receives the generic refresh reason on malformed input; `onError` also receives the parsing/validation error. Events queued before closure are ignored. Obtain a fresh canonical snapshot and start a new subscription according to your application's reconciliation flow; do not blindly retry the rejected cursor. As with any network protocol, connection loss can prevent delivery of the terminal event.

Arrow decode failures also close before `onError`: EventSource may already have advanced its internal ID, so continuing could silently skip unread rows. These failures require snapshot refresh. Exceptions thrown by schema/batch callbacks also close the stream before `onError`; the application must refresh. These callbacks must finish synchronously. Returning a Promise closes the stream because EventSource cannot wait for application acknowledgement. Ordinary network errors retain EventSource's automatic retry behavior.

## Focused tests

```sh
npm ci
npm run test:unit
npm run test:integration
npm audit
```

These tests use the actual SDK and Arrow IPC decoder with controlled EventSource delivery. They cover exact IDs, decoded duplicate rows, terminal/malformed controls, queued events, decoder failures and callback errors without a running server. `npm test` remains the separately configured live-server integration test; unit success does not qualify that integration.

TypeScript declarations are included. `test/types.test.ts` checks both browser and Node EventSource constructors and rejects assigning a cursor to a number.

## Dependencies

- [`@uwdata/flechette`](https://github.com/uwdata/flechette) — Arrow IPC decoding
- [`eventsource`](https://github.com/EventSource/eventsource) — Node.js EventSource polyfill

## License

MIT

## Production status and dependency policy

`BoilStreamConsumer` uses the legacy live-only endpoint. A schema cursor is a live
baseline, **not a delivered initial snapshot**. Separately querying a snapshot
and opening this endpoint does not guarantee a gap-free handoff. Do not claim
exactly-once delivery or durable application acknowledgements.

Dependencies are pinned with a committed lockfile: EventSource 5.1.4,
flechette 2.7.1 and Playwright 1.65.0 (checked 2026-11-07). Use `npm ci` for
repeatable qualification. The v2 client directly pins eventsource-parser 4.1.3.
The TLS transport tests use the actual installed EventSource and Arrow decoder,
a temporary trusted test CA, fragmented socket delivery, reconnect IDs and
terminal failures. They also prove an untrusted certificate is rejected. They
do not qualify server authorization, the production proxy, or real browsers.

Keep SSE for one-way browser updates. The experimental v2 client uses Fetch plus
`eventsource-parser`, header credentials, explicit application-committed resume
IDs, bounded parsing/retry and staged snapshot completion. Keep flechette
unless cross-language Arrow fixtures expose unsupported types or compression.
Bulk analytical reads belong on the binary query interfaces; base64 SSE adds
about one third to Arrow payload size before HTTP compression.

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


## Experimental snapshot client (binary Arrow or SSE)

`BoilStreamSnapshotConsumer` uses `/stream/v2` with binary Arrow by default:
`Accept: application/vnd.boilstream.arrow-stream`, matching response content type,
and `x-boilstream-stream-version: 1`. Set `format: 'sse'` for older servers; that
mode requires `text/event-stream` and `x-boilstream-sse-version: 2`. There is no
silent format downgrade. The legacy endpoint is refused. This remains a preview;
no npm publication or production capacity claim is included.

Binary frames carry complete Arrow IPC streams plus bounded cursor/control metadata.
The SDK decodes IPC directly with Flechette, without base64. It parses one frame at
a time and awaits application callbacks before consuming further frames. Contiguous
aligned payloads remain byte views; fragmentation or unaligned network views can
require a bounded copy. `decodeBinaryArrowIPC(bytes)` also exposes the decoder.
The default and maximum `maxArrowBytes` is 16MiB; lower it for smaller workloads.

```js
import { BoilStreamSnapshotConsumer } from 'boilstream-consumer';

// Supply an application store with the atomic operations described below.
export function subscribe(viewStore, getToken) {
  return new BoilStreamSnapshotConsumer('https://api.example.com/stream/v2', {
    getToken, // async ({ signal, unauthorized }) => currentOrRenewedToken
    cursor: viewStore.committedCursor,
    onSnapshotStart: ({ signal }) => viewStore.beginStaging(signal),
    onSnapshot: (table, { signal }) => viewStore.stage(table, signal),
    onSnapshotComplete: (cursor, { signal }) => viewStore.activateStaging(cursor, signal),
    onSnapshotDiscard: () => viewStore.discardStaging(),
    onBatch: (table, cursor, { signal }) => viewStore.applyAndSaveCursor(table, cursor, signal),
    onRefreshRequired: () => viewStore.invalidate(),
  });
}
// const consumer = subscribe(store, tokenProvider);
// await consumer.run(); // resolves after close(); rejects with redacted StreamError
```

The store must stage rows separately from the active view. `activateStaging`
atomically replaces that view and saves its cursor; `applyAndSaveCursor` applies a
live batch and its cursor in one transaction. Returning successfully acknowledges
that work. If a callback throws, the client stops and invalidates the view. Keep
application staging bounded (for example in IndexedDB) rather than accumulating
an unlimited snapshot in browser memory. Snapshot retries discard staging and
start from scratch. A supplied `cursor` must match already committed application
state; persisting only the cursor can lose data. This is not an exactly-once side
effect guarantee.

For local batched persistence, binary `onSnapshot` and `onBatch` contexts expose
`arrowIPC`, the validated original `Uint8Array` view. Treat it as immutable and
charge retained buffers to your queue budget. Contiguous input is shared; fragmented
wire input still needs the decoder's existing bounded assembly. SSE leaves this
field undefined. This avoids application re-encoding, not all transport/IPC copies.

An optional `getResumeCursor({ signal, previousCursor })` supplies the application's
durable replay checkpoint before each `/stream/v2` connection attempt. This is for
callbacks that accept data into a bounded pending queue before a batched local
commit. Commit data and cursor atomically; return that saved cursor here. The SDK's
`cursor` still tracks successful callbacks, so pending data can be redelivered on
retry. Deduplicate it in the application. Returning `undefined` starts a fresh
snapshot; errors refuse the attempt without using an old checkpoint. The callback
has the ordinary connection deadline/cancellation and does no per-batch work.
Live-only `/stream/v3` cursors cannot provide this recovery and reject the option.

Only one callback runs at a time. `close()` aborts network I/O, but waits for the
active application callback to settle; it cannot forcibly cancel arbitrary app
code. Callbacks receive an abort signal and must settle cooperatively. A successful
in-flight commit is retained even if close was requested; later queued events are
suppressed. Observe the `run()` promise and its `StreamError.code`.

When transport retries run out, `run()` rejects with `retry_exhausted` and retains
the last fully applied cursor. It does not call `onRefreshRequired`: keep the
matching committed view and create a new consumer with that cursor when retrying.
Incomplete snapshot staging is discarded; without a completed snapshot there is
no reusable cursor. Authentication failures, server `refresh-required`, malformed
data and application callback failures still invalidate the generation. Retry
exhaustion alone is not evidence that the server has lost replay history.

Tokens travel only in Authorization headers. The provider is called for each
connection and receives `unauthorized: true` for one renewal attempt after 401.
Keep renewed tokens in the provider's own session state. Two consecutive 401
responses stop the client. TLS verification remains enabled; redirects are refused,
credentials/cookies are omitted, and endpoint queries/userinfo are rejected.
For cross-origin deployments allow Authorization and Last-Event-ID in preflight
and expose `x-boilstream-stream-version` (binary) or `x-boilstream-sse-version`
(SSE) on responses, including CORS on error responses.

Defaults: eight consecutive retries without committed progress, jittered backoff
from 500ms to 30s, 30s per token/network read, 16MiB IPC payload, and one binary frame decoded
before each application callback. SSE compatibility permits 24MiB partial event
text and 256 queued events per bounded parser feed. Retry
hints are capped. Successful application commits reset the retry budget. Protocol,
decode and permanent HTTP failures invalidate state instead of reconnecting.
Legacy and v2 accept complete modern Arrow IPC streams; malformed base64, missing
stream framing, oversized payloads or absent schema fail closed. This does not
claim exhaustive validation of hostile FlatBuffers internals or every Arrow type.

Local verification uses independent Apache Arrow JS encoding, actual TLS Fetch and
EventSource transports, and the actual SDK in Chromium/Firefox/WebKit with CORS,
credential renewal and partial snapshot restart. The public type fixture includes
both clients. The actual native-server gate below also passed. Deployed proxy/TLS,
cluster resilience and sustained load remain separate production gates. Governed
streaming RLS/CLS is future work; current streams refuse governed sources.

### Combined browser/server qualification

From the server's `ingestion-agent` directory, with the normal native build paths
selected, run:

```sh
make MAKE_DIRENV=0 test-sse-browser SSE_SDK_DIR=/absolute/path/to/boilstream-consumer-js
```

Install this SDK's locked dependencies and all three Playwright browsers first.
The target fails when prerequisites are missing. It runs Chromium, Firefox and
WebKit against a real native BoilStream fixture, with snapshot interruption,
revoked-token renewal, exact large integers/nulls/duplicates, live application
commits, callback failure and replay from the previous committed cursor.

The six fault-injection cases retain the loopback HTTP proxy, which verifies the
real server's TLS certificate and speaks HTTP/2. Three additional `direct_*` cases
connect browsers straight to the HTTPS server. Server-side test observations
require every stream request to use H2 and report the observed TCP count. These
cases retain real authorization, Arrow snapshots, live commits and exact replay.
The direct trust harness currently targets Linux: install NSS `certutil`, OpenSSL,
a C compiler, `pkg-config` and GIO development files alongside Playwright's browser
runtime dependencies. `SSE_TEST_CERTUTIL` may name an explicit `certutil` executable.
Chromium temporarily trusts only the exact fixture peer in the current user's NSS
database; Firefox uses a private profile and WebKit a process-local GIO trust store.
Cleanup removes fixture trust. Certificate/hostname checks remain enabled.

`npm run test:browser:h2` separately runs six direct TLS/H2 SDK cases in all three
engines: trusted/untrusted TLS, three overlapping topics across two owners, mixed
Arrow POSTs, independent cancellation and exact cursor recovery after stale-owner
refusal. It records initial/cumulative sockets and mixed SSE/POST reuse. The owner
and Arrow wire are fixtures; the server target above supplies real storage and
authorization coverage. These are local integration gates; deployed edge, cold
cluster migration and sustained load remain separate qualifications.

On 2026-11-08, all six snapshot/recovery cases passed on macOS in Chromium,
Firefox and WebKit against the merged native baseline. The previously failing
Quack replay cases also passed. Server main `389f80212` contains this qualified
preview; SDK runtime `7aba755` is the matching client. Each engine checks snapshot
restart/renewal, live commit, failed application processing and exact replay.
These results qualify the local preview, not production GA.

The same server target also runs recovery scenarios. To select only those cases:

```sh
make MAKE_DIRENV=0 test-sse-browser-recovery SSE_SDK_DIR=/absolute/path/to/boilstream-consumer-js
```

They verify exact replay after a lost connection, a finite retry budget across
schema-only reconnects, deadlines when a proxy withholds the response body, and
idle cancellation with server registration cleanup. On macOS, all three engines
passed these cases and the original three snapshot scenarios. A temporary
extra-retry mutation failed the real Chromium test and was restored. These are
bounded failure tests, not sustained-load or cluster-failover qualification.

### Example validation

`npm run test:example` drives the shipped demo in Chromium, Firefox and WebKit
against independent Apache Arrow JS fixtures. It checks private snapshot staging,
exact duplicate/NULL rows, paired cursor commits, stop/resume, refresh, malformed
Arrow refusal and absence of credentials in URLs/storage. It serves the real SDK
and the installed dependencies, not a mock consumer.

`npm run test:browser` is an optional live-server smoke of this same v2 demo via
a loopback proxy with verified server TLS. Set `SERVER_URL`, matching `STREAM_TOKEN`
and `INGEST_TOKEN` for a quiet fixture topic, and `NODE_EXTRA_CA_CERTS` for a private
CA. It writes three fixture rows. `npm test` remains a legacy EventSource smoke;
neither command replaces `make test-sse-browser` in the server repository.

### Optional live server timing

Set `serverTiming: true` on `BoilStreamSnapshotConsumer` to request
`X-BoilStream-Timing: 1`. A timing-enabled producer must also set that header on
its HTTP Arrow ingestion request. The `onBatch(table, cursor, context)` callback
then receives optional `context.serverTiming` samples, each containing
`row_start`, `rows`, `ingress_to_publication_us`, and `publication_to_enqueue_us`.
Row offsets index the decoded batch, including gaps for untimed producer groups.
Durations use one owning server's monotonic clock: HTTP arrival to committed
publication, then to output-slot admission just before private framing/enqueue.
They exclude subsequent socket/network
and browser time. They are diagnostic measurements, not authority or durable data.

New servers may also include `pipeline_us`: nine durations for ingress→router,
persistence sink queue, writer admission/decode/queue, scope queue, publication
planning, planned→local commit, publication confirmation, completion observation,
and fanout→enqueue. The first seven partition ingress→publication; the last two
partition publication→enqueue. The SDK rejects incomplete or overlapping
partitions (allowing integer microsecond rounding). This optional field is absent
when the server cannot provide a complete timeline; absence never means zero time.

Binary responses carry timing as kind7 JSON. SSE responses use `event: timing`
with **no SSE id**. Both place diagnostics immediately
preceding its live `batch` in the same server queue item. Its JSON is
`{"version":1,"cursor":"r1.…","samples":[…]}`. The SDK validates the matching cursor,
nonoverlapping row ranges, safe nonnegative integer durations, at most 64 samples
and at most 24 KiB of JSON. It never advances a cursor for a diagnostic event.
Pending diagnostics are discarded on reconnect; batch application must finish
before its cursor commits. Malformed diagnostics fail closed.

Without opt-in the server sends the unchanged v2 stream. Older servers, historical
replay, untimed producers and batches exceeding diagnostic limits omit timing;
`context.serverTiming` is then undefined. No additional polling is performed.

### Direct owner discovery (snapshot v2)

Set `ownerRouting: { allowedOrigins: ['https://owner-a.example', 'https://owner-b.example'] }`
on `BoilStreamSnapshotConsumer` to discover before each connection attempt. The
constructor URL identifies the trusted discovery seed (`/stream/v2/owner`); its
origin is automatically trusted. Additional entries must be explicit HTTPS origins
from deployment configuration. Omit the option for manually addressed streams.

Discovery and streaming use the same attempt credential and retry budget, omit
cookies, reject redirects, and share the supplied `fetch`. A 421 rediscoveres without
invalidating the applied cursor. A 401 permits one credential refresh at the same
endpoint; 403 stops. Discovery bodies are limited to 4 KiB and one I/O deadline.
Cancellation disposes response bodies, including fetch responses that arrive late.
This adds no SSE framing or cursor format and makes no browser TCP-count guarantee.

### Native shared HTTP/2 transport

```js
import { createHttp2Fetch } from 'boilstream-consumer/native';

const transport = createHttp2Fetch({ allowedOrigins: ['https://owner.example'] });
// Pass this same transport.fetch to every snapshot consumer and ingestion request.
// Each consumer keeps its own credential, applied view, cursor and cancellation.
// await transport.fetch('https://owner.example/ingest/<token>', { method: 'POST', body: arrowBytes });
// await transport.close() during logout/process shutdown.
```

One pool has one immutable TLS configuration and one accepting connection per
canonical origin. GOAWAY may temporarily retain one draining connection beside
its replacement. Credentials never select a pool entry. TLS verification stays
enabled; `ca` selects a private trust store when needed. This native entry has no
HTTP/1 fallback, redirect following, or automatic request replay.

A complete early HTTP response remains readable when the server stops an
unfinished upload with `NO_ERROR`. The upload source is cancelled and released;
truncated responses and error resets still fail. The transport never retries
the request: callers must validate the server's full non-admission contract
before deciding whether a write can be attempted again.

Defaults bound each origin to 64 retained responses, with one slot reserved for
finite discovery/ingestion; the pool holds at most 8 origins and 64 pending
requests (8 MiB of queued byte bodies). Queue/connection/response-header setup
has a 10-second deadline; idle sessions and unread bodies expire after 30 seconds.
Bodies retain admission until consumed or cancelled, even after END_STREAM.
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
or failed callbacks do not commit it. The existing snapshot consumer stays on
`/stream/v2` with its original `r1` replay semantics. Do not mix the two cursor types
or assume that reconnecting a live consumer replays the disconnected interval.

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

Governed v2 snapshots use opaque `g1r.` checkpoints. Both snapshot lifecycle
callbacks receive `context.governed === true`; stage a fresh view and replace it
atomically only after snapshot completion. Resume sends the exact applied
checkpoint. A time-dependent policy may require a fresh snapshot; the existing
`refresh_required` path clears the obsolete cursor before another view starts.
The SDK rejects mixed raw/private cursors and physical timing in this mode.

For private history, call `await consumer.compareCoverage(snapshotCursor, liveMarkers)`
inside `onSnapshotComplete`, before activating the staged view. It sends one finite
POST to the authenticated owner's `/stream/coverage` API and returns an ordered
boolean for each marker, preserving duplicates. It accepts at most2048 private live
markers, bounds the JSON response to32KiB, and uses the consumer's authentication,
trusted-owner discovery, retry limits, cancellation and deadline. It does not change
the stream acknowledgement. A failed comparison returns no partial answer; leave
staging uncommitted. The local helper below deliberately refuses private markers.

Compare a captured overlay set, then atomically replace the governed snapshot and
reapply uncovered overlays plus any newly arrived overlays. A changed mask or
omitted row must replace old snapshot state; coverage does not prove equal payloads.
A foreign authority/runtime marker requires a fresh view, not a local guess that
it is uncovered. Atomic application reconciliation remains the application's job.

To reconcile a separate v2 snapshot with live batches, use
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
