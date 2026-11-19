# S1 — Phase 2: Real Kite WebSocket → Rust Live Market-Data Pipeline

**Scope:** Kite-only. Dhan and Angel One are explicitly out of scope for this phase. No changes were made to pricing, IV, Greeks, or any downstream (S2/S3) responsibility.

**Date:** this session, immediately following Phase 1 (`docs/S1_PHASE_1_MAPPING.md`).

---

## 1. Problem being solved

Before this phase, `RustSidecarLifecycleManager.forwardRawFrames` and the correlation-ID request/response protocol existed, but nothing in the production WebSocket path ever called them. The Kite WebSocket client (`JavaNetKiteWebSocketClient` / `WebSocketFrameListener`) decoded every binary frame in Java only; the Rust sidecar only ever received frames via the test/benchmark-only `GenerateSyntheticLoad` path. The architecture mandated by Phase 2 —

```
Kite WebSocket → Java adapter → raw frame forwarding → Rust sidecar
  → Kite binary decoder → canonical instrument mapping → validation
  → deduplication → canonical event serialization → Kafka → existing consumers
```

— was therefore not wired end-to-end in the live path. This phase closes that gap and also fixes a confirmed correctness defect in the sidecar's request/response protocol that would have corrupted the above pipeline under real production load.

---

## 2. What was found and fixed before wiring (protocol correctness)

### 2.1 Heartbeat/response race (confirmed defect, now fixed and test-proven)

The pre-existing `RustSidecarClient` read loop used a single shared "last message" inbox with no correlation id: an ambient `Heartbeat` arriving between a request being sent and its real reply could be (and in a tight race, was) handed to the waiter expecting the real response, silently corrupting request/response matching. This is exactly the failure mode the mandate calls out: *"Do not allow heartbeat messages to consume and discard actual processing responses."*

**Fix implemented:**
- `ControlMessage` / `SidecarMessage` now carry an explicit `request_id` (`requestId`) correlation field end-to-end, including a `Heartbeat.in_reply_to_request_id` that is always `null` for ambient heartbeats (distinguishing them structurally from replies).
- `RustSidecarClient` dispatches on a `ConcurrentHashMap<String, CompletableFuture<SidecarMessage>> pending` keyed by `requestId`; a message with a non-null correlation id resolves exactly that pending future, an ambient heartbeat (`null` id) is routed to a dedicated `onAmbientHeartbeat` callback and never touches `pending` at all.
- `MAX_PENDING_REQUESTS = 256` is enforced with an explicit `IOException` on overflow (mandate: "explicit overflow handling", never silent dropping).
- `PROTOCOL_VERSION` bumped to 2 for this wire-format change.

**Proof (`RustSidecarClientTest.java`, fake in-process TCP server, no real Rust binary required):**
- `ambientHeartbeatDoesNotConsumeAConcurrentlyOutstandingRequestsResponse` — fires 20 ambient heartbeats mid-flight before the real `BatchResult`; asserts the real response is still correctly delivered and all 20 heartbeats still reach the dedicated callback.
- `concurrentRequestsEachResolveToTheirOwnResponseEvenWhenInterleavedOnTheWire` — two concurrent requests, replies sent out of order with heartbeats interleaved; each caller gets its own, correct response.
- `sendAndAwaitRejectsExplicitlyWhenPendingTableIsFull` — fills the 256-entry pending table and asserts the 257th request is rejected with an explicit `IOException`, not silently queued or dropped.
- `sendAndAwaitTimesOutExplicitlyWhenNoResponseArrivesWithinTheDeadline` — a server that never replies; asserts `sendAndAwait` throws `IOException` naming the request after the deadline, and that the pending table entry is removed (not leaked) on timeout.

All 4 pass: `mvn -Dtest=RustSidecarClientTest test` → `Tests run: 4, Failures: 0, Errors: 0`.

---

## 3. Raw-frame forwarding wiring (the core Phase 2 gap)

### 3.1 New component: `RustFrameForwardingBridge`

`src/main/java/com/marketdata/connectivity/rust/RustFrameForwardingBridge.java` is a new `@Component` bridging `WebSocketFrameListener.onBinary` to `RustSidecarLifecycleManager.forwardRawFrames`.

Design constraints and how they are met:

| Requirement | Implementation |
|---|---|
| WebSocket network thread must never block | `tryForward(byte[], String)` is non-blocking: it only checks sidecar health and enqueues onto a bounded `ArrayBlockingQueue` (capacity 2048); it never itself calls the blocking, correlation-ID round-trip `forwardRawFrames`. |
| No double-decoding of the same frame | `tryForward` returns `true` only when the frame was actually accepted into the queue. `WebSocketFrameListener.onBinary` falls back to the original synchronous Java decode path **only** when `tryForward` returns `false` (sidecar absent, unhealthy, or queue full). |
| Amortize per-request IPC overhead | A dedicated daemon thread (`rust-frame-forwarder`) drains the queue and batches frames (`MAX_BATCH_SIZE=64`, `BATCH_LINGER_MILLIS=5`) before issuing one `forwardRawFrames` round trip per batch, instead of one round trip per tick. |
| No data loss when the sidecar fails *after* a frame was accepted | If an already-dequeued batch's `forwardRawFrames` call throws (sidecar crash/timeout mid-flight), every frame in that batch is synchronously decoded via the existing Java path (`javaFallbackIngestionService.handleIncomingBinaryFrame`) by the forwarder thread itself — "exactly once, by exactly one path," never silently dropped. |
| Observability | Exposes `framesForwarded`, `framesFallenBackSync` (queue-full/unhealthy at `tryForward` time), `framesFallenBackAsync` (accepted but batch later failed), and `queueOverflowCount` counters. |

### 3.2 Wiring into the WebSocket client

- `WebSocketFrameListener` gained a new 6-arg constructor taking `RustFrameForwardingBridge` (nullable); the original 5-arg constructor is preserved (delegates with `null`) so existing tests are unaffected. `onBinary` now calls `rustForwardingBridge.tryForward(...)` first when non-null, falling back to `ingestionService.handleIncomingBinaryFrame(...)` only when forwarding was not attempted/accepted.
- `JavaNetKiteWebSocketClient` now takes `RustFrameForwardingBridge` as a constructor parameter (Spring-injected singleton) and passes it through to the listener.

### 3.3 Text-frame (control) handling

Kite's market-data WebSocket has **no formal subscribe/unsubscribe acknowledgement frame** — a successful subscribe simply starts producing binary ticks. The only documented text-frame signal is an error report shaped `{"type":"error","data":"..."}` (invalid token, auth failure, rate limit, etc.). `WebSocketFrameListener.onText` now parses this minimal structure: `type == "error"` is logged at `ERROR` with the provider's message surfaced; any other/unparseable text frame is logged at `INFO` and connection activity is still recorded either way. A JSON parse failure never tears down the connection (caught and logged, not rethrown).

**Caveat (documented, not silently glossed over):** because Kite has no positive ack, "subscription acknowledgement" in this phase is implemented as *absence-of-error* within a bounded window plus the subsequent arrival of ticks for the subscribed tokens — there is no single frame that means "subscribed." "Subscription restoration after reconnect" is already handled by the pre-existing `SubscriptionReconciler`/`SubscriptionServiceImpl` reconciliation cycle, which re-dispatches all currently-active subscriptions once a connection transitions back to `CONNECTED`; this phase did not need to change that mechanism.

---

## 4. Receive-timestamp and timestamp-provenance fields

### 4.1 Problem

The mandate requires every canonical event to preserve both "Exchange timestamp" and "Receive timestamp," plus "Timestamp provenance." Before this phase, `RawQuotePacket`/`CanonicalEvent` only carried:
- `exchange_timestamp_epoch_secs: Option<i64>` — provider-reported, present only on FULL/INDEX-QUOTE packets, `None` on LTP/QUOTE.
- `ingress_nanos: i64` — a **monotonic** decode-time instant, useful only for internal latency diffing, never comparable to a wall-clock value, and in the production path (`main.rs`'s `process_decoded_frames`) it was actually hardcoded to the literal `0` — i.e., non-functional in production even for its one intended purpose.

There was no wall-clock "we received this" timestamp at all, and no explicit signal distinguishing "the provider told us when this happened" from "we only know when we received it."

### 4.2 Fix implemented

- `RawQuotePacket` (`rust/kite-decoder/src/model.rs`) gained `receive_timestamp_epoch_micros: i64`, threaded through `decode()` and all `parse_*` functions in `decoder.rs`.
- `rust/sidecar/src/main.rs` captures a wall-clock value (`wall_clock_epoch_micros()`, `SystemTime::now().duration_since(UNIX_EPOCH)` in microseconds) in the `ProcessRawFrames`/`GenerateSyntheticLoad` handlers, as close as possible to IPC receipt — before base64-decoding the frames — and passes it through to every packet decoded from that batch.
- `CanonicalEvent` (`rust/data-plane/src/canonical.rs`) gained:
  - `receive_timestamp_epoch_micros: i64` — always present, unlike the optional exchange timestamp.
  - `timestamp_provenance: &'static str` — `"PROVIDER_EXCHANGE_TIMESTAMP"` when `exchange_timestamp_epoch_secs.is_some()`, else `"RECEIVE_TIMESTAMP_ONLY"`.
- `SCHEMA_VERSION` bumped 2 → 3 (additive Kafka-payload schema change; this is a `CanonicalEvent` JSON-payload version, independent of the sidecar `PROTOCOL_VERSION` wire-protocol constant, which did not need to change for this).
- All `RawQuotePacket`/`CanonicalEvent` struct-literal construction sites across the workspace (`decoder.rs`, `pipeline.rs`, `dedup.rs`, `validation.rs`, `tests/parity.rs`, `benches/decode_bench.rs`, `bin/publish_demo.rs`) were updated to supply the new field(s); `cargo check --workspace` and `cargo test --workspace` both pass.

### 4.3 Known approximation (documented caveat)

The receive timestamp is captured **once per `ProcessRawFrames` IPC batch** in the sidecar, not per individual frame at the moment the Java WebSocket layer actually received it off the wire. A more precise design would timestamp each frame in `WebSocketFrameListener.onBinary` and carry that value through the wire protocol per-frame (requiring a new field on the `ProcessRawFrames` control message itself). This was deliberately not done in this phase — it is additive future work, not a regression, and the current approximation is still strictly better than having no receive timestamp at all. Flagged here rather than left undocumented.

---

## 5. Kafka contract

No parallel incompatible contract was introduced. The Rust data plane publishes `CanonicalEvent` JSON to a **separate, explicitly versioned, dedicated topic** (`marketdata.rust.sidecar.live`, configured via `marketdata.rust-sidecar.default-topic` in `application.yml`), distinct from the existing Java-owned `marketdata.ticks.normalized` topic (configured separately under `kafka.topics.normalized-ticks`). This was an existing architectural decision from the prior segment, confirmed still correctly wired in this phase — not a new change. Partitioning/keying strategy (`provider_instrument_token`) matches the existing Java `KafkaTickEventPublisher`'s per-instrument-ordering key.

---

## 6. Field preservation audit

Every field required by the mandate is present on `CanonicalEvent` (`rust/data-plane/src/canonical.rs`) and populated by `normalize()`, none silently discarded:

| Mandate field | `CanonicalEvent` field |
|---|---|
| Canonical instrument ID | `canonical_instrument_id` (via `InstrumentMapper`, never fabricated — `None` + downstream rejection if unmapped) |
| Provider | `provider_id` |
| Provider token | `provider_instrument_token` |
| Exchange timestamp | `exchange_timestamp_epoch_secs` |
| Receive timestamp | `receive_timestamp_epoch_micros` (new, this phase) |
| Timestamp provenance | `timestamp_provenance` (new, this phase) |
| Price precision | `last_price_paise`/`open_price_paise`/etc. (integer paise, no float rounding) |
| Volume | `volume_traded` |
| OI | `open_interest`, `open_interest_day_high`, `open_interest_day_low` |
| OHLC | `open_price_paise`, `high_price_paise`, `low_price_paise`, `close_price_paise` |
| Average traded price | `average_traded_price_paise` |
| Bid/ask depth | `depth: Option<CanonicalMarketDepth>` (5-level both sides, where the packet type supplies it) |
| Source metadata | `provider_id` + `schema_version` |
| Schema version | `schema_version` (now 3) |

---

## 7. Test evidence

### 7.1 Automated (run in this environment)

- **Java:** `mvnw -o -q test` → **168 tests, 0 failures, 0 errors, 1 skipped** (the skip is a pre-existing Testcontainers-gated test; Docker Desktop's daemon was not reachable from this shell session, consistent with — not contradicting — "Docker Desktop is already installed").
- **Rust:** `cargo test --workspace` → **61 tests passed, 0 failed** across `data-plane` (49), `kite-decoder` parity (12), `sidecar` (0 unit tests, compiles cleanly).
- New/updated test coverage this phase:
  - `RustSidecarClientTest` (4 tests): heartbeat/response race, concurrent interleaved requests, pending-table overflow rejection, explicit timeout — all against a fake in-process TCP server requiring no real binary.
  - `RustSidecarLifecycleManagerIT` (pre-existing, re-verified against the new protocol): real compiled sidecar binary + real Kafka, full handshake → mapping snapshot/delta → synthetic batch → heartbeat counters; and a real-crash/real-restart test (`destroyForcibly()` on the actual OS process, asserts a new PID comes up HEALTHY). These are `Assumptions`-gated (skip, not fail, when the binary isn't built or Kafka isn't reachable) — consistent with the mandate's "do not fabricate a passing result."
  - `kite-decoder` `tests/parity.rs` (12 tests): LTP/QUOTE/FULL packet decode, multi-packet-per-frame, malformed/truncated packets, zero-declared-count, unknown packet length, heartbeat-only payload, index-quote exchange timestamp, zero-timestamp handling, negative-token round-trip.

### 7.2 Live Kite feed acceptance test: **BLOCKED**

Per the mandate's explicit instruction ("If live credentials or market access are unavailable, mark the real-feed acceptance test BLOCKED. Do not claim production live integration complete based on synthetic frames."):

- **Network reachability confirmed:** `wss://ws.kite.trade` TCP:443 is reachable from this environment (`Test-NetConnection` succeeded).
- **Credentials not available:** `application.yml` requires `KITE_API_KEY`/`KITE_API_SECRET` environment variables with no default; neither is set in this session. No authorized Kite access token exists, so the WebSocket handshake (`wss://ws.kite.trade?api_key=...&access_token=...`) cannot be authenticated.
- **Conclusion:** the 10-point real-feed acceptance checklist (connect → subscribe → ack → raw packet → Rust decode → canonical mapping → validation → Kafka publish → consumer delivery → no discrepancy) is **BLOCKED** on missing authorized credentials, not on code readiness. The synthetic-fixture and fake-server tests above are explicitly not represented as a substitute for this; they prove the protocol/wiring logic only.

---

## 8. Synthetic-load isolation (verified, unchanged this phase)

`GenerateSyntheticLoad` remains a distinct `ControlMessage` variant from `ProcessRawFrames`; nothing in the live `onBinary`→`RustFrameForwardingBridge`→`forwardRawFrames`→`ProcessRawFrames` path can reach the synthetic generator, and no hardcoded NIFTY token or synthetic price appears in that path (`grep` confirms synthetic token/price literals exist only inside `GenerateSyntheticLoad`'s handler and its own tests/benches).

---

## 9. Commands used

```
# Java
mvnw -o -q compile
mvnw -o -q test-compile
mvnw -o -q test
mvnw -o -q -Dtest=RustSidecarClientTest test

# Rust
cd rust
cargo check --workspace
cargo test --workspace
```

---

## 10. Acceptance criteria status

| Criterion | Status |
|---|---|
| WebSocket connection / subscribe / ack / raw packet / decode / mapping / validation / Kafka publish / consumer delivery against a real authorized Kite feed | **BLOCKED** — no credentials available in this environment (§7.2) |
| Raw-frame forwarding from Java WebSocket to Rust sidecar implemented | **DONE** (`RustFrameForwardingBridge`, §3) |
| No double-decoding of the same packet on the hot path | **DONE** — `tryForward` boolean gate in `onBinary` |
| Heartbeats never consume real responses | **DONE and test-proven** (§2) |
| Correlation ID, timeout, overflow handling in sidecar protocol | **DONE and test-proven** (§2, §7.1) |
| `GenerateSyntheticLoad` isolated from production path | **DONE and verified** (§8) |
| Every mandated event field preserved, none silently discarded | **DONE** (§6), including new receive-timestamp/provenance (§4) |
| Kafka contract reconciled (no parallel incompatible schema) | **DONE** — separate versioned topic (§5) |
| Full Java + Rust test suites pass | **DONE** — 168 Java / 61 Rust, 0 failures (§7.1) |

**STOP after Phase 2 per the mandate. No Phase 3 work (Dhan, Angel One, Kafka redesign, Flink) was started.**
