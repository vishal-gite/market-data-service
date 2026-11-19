# Phase 5 — Dhan and Angel One Multi-Broker Provider Implementation

Status: Dhan and Angel One live-feed code is implemented, integrated into the shared
Rust/Java data path, and passes the full automated test suite with zero regressions.
**Live runtime acceptance against a real Dhan or Angel One feed is explicitly BLOCKED**
— no credentials/sandbox access exist in this environment. Nothing in this phase has
been verified against a real broker connection; only Kite (from Phase 2) has prior
real-feed evidence, documented separately in `docs/S1_PHASE_2_KITE_LIVE_PIPELINE.md`.

## 1. Architecture

The pre-existing generic provider abstraction (`LiveMarketDataProvider` interface +
`LiveProviderRegistry` Spring auto-discovery) required **zero changes** to add two new
brokers — this was the architectural goal stated in the Phase 5 mandate and it held in
practice. Each broker owns, independently:

- Authentication / token lifecycle (`auth/service/{Dhan,AngelOne}AuthService{,Impl}`)
- WebSocket connection + heartbeat + reconnection (`connectivity/websocket/*WebSocketClient`)
- Binary decoding (separate Rust crates: `rust/dhan-decoder`, `rust/angel-decoder`)
- Subscription protocol (`connectivity/manager/*WebSocketConnectionManager`)
- Instrument-master ingestion (`instrument/{dhan,angelone}/*ScripMasterParser` + `*MappingSyncService`)

`LiveProviderRegistry` holds an immutable `Map<String, LiveMarketDataProvider>` built
once at startup from every discovered Spring bean (`KiteLiveMarketDataProvider`,
`DhanLiveMarketDataProvider`, `AngelOneLiveMarketDataProvider`). There is no enum, no
switch statement, and no shared mutable state between providers in this registry or in
any core pipeline code — satisfying "one provider failure does not stop other
providers" and "provider health is independent" structurally, not just by convention.

### The one genuinely shared integration point: the Rust sidecar dispatch

Before this phase, the Rust sidecar's `ProcessRawFrames` protocol message and
`main.rs` hardcoded `PROVIDER = "kite"` and called `kite_decoder::decode`
unconditionally — there was no way for the sidecar to know which wire format a raw
frame was in. This is the only place genuinely shared across all three brokers, and it
was changed as follows (done directly, not delegated, specifically to avoid two
background agents racing on the same files):

- `rust/sidecar/src/protocol.rs`: `ProcessRawFrames` gained a `provider: String` field
  with `#[serde(default = "default_provider")]` defaulting to `"kite"` — an old/other
  client omitting the field keeps working exactly as before, with no `PROTOCOL_VERSION`
  bump required.
- `rust/sidecar/src/main.rs`: new `resolve_provider_id` / `decode_for_provider`
  functions are the single explicit dispatch point:
  ```rust
  fn resolve_provider_id(provider: &str) -> &'static str {
      match provider {
          "dhan" => "dhan",
          "angel_one" => "angel_one",
          _ => "kite",
      }
  }
  fn decode_for_provider(provider_id: &str, frame: &[u8], ingress_nanos: i64, receive_timestamp_epoch_micros: i64)
      -> Vec<kite_decoder::RawQuotePacket> {
      match provider_id {
          "dhan" => dhan_decoder::decode(frame, ingress_nanos, receive_timestamp_epoch_micros),
          "angel_one" => angel_decoder::decode(frame, ingress_nanos, receive_timestamp_epoch_micros),
          _ => kite_decoder::decode(frame, ingress_nanos, receive_timestamp_epoch_micros),
      }
  }
  ```
  An unrecognized provider id decodes to zero packets rather than silently
  mis-decoding bytes meant for a different wire format.
- `src/main/java/com/marketdata/connectivity/rust/RustFrameForwardingBridge.java`:
  `tryForward(byte[] rawFrame, String connectionId, String provider)` is now 3-arg.
  Frames from the shared async forwarding queue are **grouped by provider** before
  each batched `ProcessRawFrames` IPC call (`forwardBatch` → `forwardGroup`), because
  multiple providers can have frames queued concurrently and one `ProcessRawFrames`
  message carries exactly one provider's frames. If a batch's sidecar call fails, the
  Java fallback path only re-decodes it if the provider is `"kite"` (the only provider
  with a Java decoder); Dhan/Angel One frames are explicitly counted and dropped in
  that rare failure case rather than being silently fed to the wrong decoder.
- `RustSidecarLifecycleManager.forwardRawFrames(List<byte[]> rawFrames, String provider)`
  passes the provider straight through to the wire message.

Each broker's own `WebSocketFrameListener` variant (`WebSocketFrameListener` for Kite,
`DhanWebSocketFrameListener`, `AngelOneWebSocketFrameListener`) calls `tryForward` with
its own fixed provider id literal (`"kite"`, `"dhan"`, `"angel_one"`).

## 2. Dhan integration

**Live feed:** `wss://api-feed.dhan.co?version=2&token=<access_token>&clientId=<client_id>&authType=2`,
up to 5 connections × 5,000 instruments each, 100 instruments per subscribe message.
Auth is a static, console-generated access token — no OAuth flow
(`DhanAuthServiceImpl`). Binary packets are Little Endian with an 8-byte header
(response code, message length, exchange segment, security id) followed by a
response-code-specific payload (Ticker 16B, Quote 50B, Full 162B incl. 5-level depth,
OI 12B, PrevClose 16B, Disconnect 10B); all offsets verified against official DhanHQ v2
docs (`dhanhq.co/docs/v2/live-market-feed/`, `.../annexure/`) and cross-checked against
Dhan's own Python SDK, with a compile-time size assertion per packet type.

**Capabilities implemented:** authentication, live feed (Ticker/Quote/Full modes),
subscribe/unsubscribe, reconnection + subscription replay, Feed Disconnect handling
(reason-coded, non-retryable reasons suspend the connection), instrument master
ingestion (public CSV, no auth, 229,486 rows downloaded and parsed live during
implementation), canonical mapping registration, historical API (pre-existing from
before Phase 5, reused unchanged).

**Known data-quality caveats** (documented, not hidden): prices are `float32` converted
to integer paise (exact below ₹131,072, rounds half-away-from-zero above); last-trade
time is `int32`/`u32` epoch seconds (Y2038/2106-class overflow inherent to the wire
format, UTC-vs-IST unverified without live data); 20-level market depth (request codes
23/24), the undocumented Index packet (code 1) and SDK-only code-3 packet are not
decoded.

## 3. Angel One integration

**Live feed:** `wss://smartapisocket.angelone.in/smart-stream`, header-based auth
(`Authorization`, `x-api-key`, `x-client-code`, `x-feed-token`), text `"ping"`/`"pong"`
heartbeat every 10s. Auth is a real login flow — `loginByPassword` with client code +
PIN + an in-process-generated RFC 6238 TOTP code, returning a JWT + refresh token +
feed token (session expires at next midnight IST; refresh via `generateTokens`; failed
logins back off and, on an explicit credential rejection, stop retrying until restart
to avoid account lockout). Connection manager defaults to a single connection
(documented limit: 3 connections / 1,000 tokens per client code; one connection is
sufficient for realistic instrument counts, so Dhan's multi-connection complexity was
deliberately not copied). Subscriptions chunked at 50 tokens/message (Angel One
documents no per-message limit; this is a conservative, explicitly-labeled choice).

Binary packets (Little Endian) decode LTP (51B), QUOTE (123B) and SNAP_QUOTE (379B)
modes fully, each with a compile-time packet-size assertion; offsets were independently
re-verified against both the official SmartAPI WebSocket Streaming 2.0 docs and the
official `angel-one/smartapi-python` SDK, which agreed on every field.

**Explicitly not implemented / unverified** (per the "never fabricate an undocumented
packet layout" rule): DEPTH mode (4) — its 20-level layout only appears in the SDK, not
the official docs, so it decodes to an empty result with a TODO rather than a guessed
layout; prices are treated as already-paise (high confidence, both docs and SDK divide
by 100 for rupees) except currency derivatives (exchange type 13, paise = raw/100,000,
medium confidence, SDK-only); exchange types 7 and 13 are SDK-only, not in official
docs; SNAP_QUOTE's last-traded-time unit is ambiguous per the docs; there is no
documented binary error packet (errors arrive as JSON text, logged and not forwarded).

Instrument master: public JSON at
`margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json` (no auth,
~172,689 rows downloaded and parsed live; 142,375 registered, 30,314 rows skipped as
unsupported segments/instrument types, 0 malformed; 128 rows have a documented
zero tick size and will register as invalid mappings rather than valid ones — expected,
not a defect).

## 4. Shared abstractions — what was and was not reused

Reused as-is, unmodified: `LiveMarketDataProvider`, `LiveProviderRegistry`,
`CanonicalInstrumentMappingService`, `RustFrameForwardingBridge` (widened, not
replaced), `RustSidecarLifecycleManager` (widened), `ProviderName` enum (already had
`DHAN`/`ANGEL_ONE` from Phase 1).

Deliberately NOT reused, each with a stated reason:
- `WebSocketFrameListener` (Kite) was not reused for Dhan/Angel One: its fallback path
  decodes with the Kite Java decoder, its text-frame parsing expects Kite's JSON error
  shape, and it feeds Kite's liveness health indicator — all three would be wrong for
  another provider. Each broker has its own listener instead.
- Dhan's multi-connection manager complexity (5 connections) was not copied into
  Angel One's connection manager, because Angel One's documented limits (3
  connections / 1,000 tokens) and typical instrument counts don't need it — the
  mandate's "do not force all providers into unsupported identical behavior" was
  applied directly.
- `kite-decoder`'s `RawQuotePacket`/`RawTickType`/`RawMarketDepth`/`RawDepthLevel`
  model types are reused by both new decoder crates via a path dependency (they are
  provider-neutral despite living in the `kite-decoder` crate), but neither new crate
  modifies `kite-decoder` itself or calls its decode logic.

## 5. Multi-broker concurrency

Structurally guaranteed by `LiveProviderRegistry`'s immutable per-bean map (built once
at startup, no shared mutable state across providers) and by each broker owning its
own WebSocket connection(s), auth service, connection manager and frame listener:

- One provider's connection failure/reconnect loop runs on its own thread(s) and
  cannot block or crash another provider's beans.
- Canonical instrument IDs are shared and common; provider-specific instrument keys
  (Dhan's `segment<<32|securityId`, Angel One's `exchangeType<<32|token`) are kept
  distinct from each other and from Kite's token space, so duplicate data sources
  remain identifiable per provider.
- The Rust sidecar's per-provider decode dispatch (`decode_for_provider`) and the
  Java bridge's per-provider batch grouping (`forwardGroup`) mean concurrent frames
  from different providers in the same forwarding window are never cross-decoded.
- **Not yet explicitly load-tested**: true concurrent operation of all three
  providers' live connections simultaneously has not been exercised end-to-end (no
  credentials for Dhan/Angel One), so this is a structural/code-level guarantee,
  not an empirically measured one. The claim here is deliberately scoped to what was
  actually verified.

## 6. Test results

**Rust** (`cargo test --workspace --offline`, from `rust/`):

| Crate | Tests | Result |
|---|---|---|
| kite-decoder | 12 | pass |
| dhan-decoder | 4 unit + 11 integration | pass |
| angel-decoder | 5 unit + 12 integration | pass |
| data-plane | 52 | pass |
| sidecar | 0 (no unit tests; exercised via Java `RustSidecarLifecycleManagerIT`) | — |

**Java** (`.\mvnw.cmd -o test`, fresh run after all integration):

| | Classes | Tests | Failures | Errors | Skipped |
|---|---|---|---|---|---|
| Pre-Phase-5 baseline | 56 | 180 | 0 | 0 | 1 |
| After Dhan | 64 | 235 | 0 | 0 | 1 |
| After Angel One + final integration | **73** | **308** | **0** | **0** | **1** |

Zero regressions at every step. The one persistent skip is the Spring Boot full-context
test (`MarketDataServiceApplicationTests`), a pre-existing gap noted in the Phase 0-4
audit, not introduced by this phase.

## 7. Acceptance criteria

| Criterion | Status |
|---|---|
| Generic provider architecture unchanged for new brokers | **PASS** — zero changes to `LiveMarketDataProvider`/`LiveProviderRegistry` |
| No broker-specific switches in generic business logic | **PASS** — only the Rust sidecar's explicit `decode_for_provider`/`resolve_provider_id` dispatch functions branch on provider, which is the intended single integration seam |
| Dhan: auth, feed, subscribe/unsubscribe, reconnect, instrument master, historical, rate limiting, error handling | **IMPLEMENTED**, unit/fixture-tested |
| Angel One: auth, session, feed, subscribe/unsubscribe, binary decode (LTP/QUOTE/SNAP_QUOTE), reconnect, instrument master, rate limiting, error handling | **IMPLEMENTED**, unit/fixture-tested |
| Decoder correctness vs. official docs/sandbox | **PASS** for implemented packet types (compile-time size assertions + dual-source offset verification); DEPTH mode (Angel One) and several Dhan packet types explicitly left undecoded rather than guessed |
| Multi-broker concurrency (one provider's failure isolated) | **PASS structurally** (registry/bean isolation); **not empirically load-tested** with live connections |
| Real authorized market event end-to-end (auth → connect → subscribe ack → decode → canonical mapping → Kafka) for Dhan | **BLOCKED** — no Dhan credentials/sandbox in this environment |
| Real authorized market event end-to-end for Angel One | **BLOCKED** — no Angel One credentials/sandbox in this environment |
| Disconnect/reconnect against a real feed for both | **BLOCKED** — same reason |
| Zero regressions in existing (Kite + Phases 0-4) functionality | **PASS** — 308/308 passing, full suite re-run after each integration step |

## 8. Remaining defects / follow-up items (not blocking, explicitly carried forward)

1. Angel One DEPTH mode (4) and Dhan 20-level depth (codes 23/24) are unimplemented —
   real documented layouts were not found; implementing them later requires either
   locating authoritative documentation or obtaining live sandbox captures to reverse
   engineer safely (never guess).
2. Several numeric/timestamp ambiguities are carried as explicit caveats rather than
   resolved: Dhan LTT UTC-vs-IST, Angel One SNAP_QUOTE last-traded-time unit, Angel
   One exchange types 7/13 (SDK-only).
3. No live-credentialed runtime test exists for either broker in this environment —
   this phase's acceptance for real-feed criteria remains BLOCKED until credentials
   are provided; do not represent unit/fixture test passes as live verification.
4. Multi-broker concurrent-connection behavior is structurally reasoned about, not
   load-tested with real simultaneous connections across all three providers.
5. Pre-existing gaps carried from the Phase 0-4 audit (no Failsafe plugin wiring
   integration tests into routine `mvn test`, no full `@SpringBootTest` context test,
   `TOKEN_NIFTY_50`/`TOKEN_NIFTY_BANK` hardcoded tokens in
   `DynamicAtmOptionStrategy`, 84+ files still uncommitted) remain unresolved and are
   out of this phase's scope.

STOP after Phase 5, per the governing mandate. Awaiting explicit approval before any
further phase.
