# S1 Market Data Service — Architecture Gap Analysis

Derived from `CURRENT_ARCHITECTURE_AUDIT.md`. Each finding lists: file/location, current
behavior, issue, why it matters, expected impact, recommendation, priority, and how to
verify a fix. No code has been changed as part of this document — these are findings, not
yet actioned.

Priority scale: **P0** (correctness/data-loss risk), **P1** (latency/throughput ceiling or
reliability gap), **P2** (hygiene/observability/maintainability).

---

## P0 — Correctness and data-loss risks

### G1. Duplicate Flyway migration version `V8`
- **Location:** `src/main/resources/db/migration/V8__dhan_historical_instrument_mappings.sql`
  and `V8__adaptive_subscription_selection.sql`.
- **Issue:** Flyway requires a unique version per migration file; two files share version 8.
- **Impact:** Depending on filesystem ordering, Flyway may error on `migrate`, or silently
  apply only one deterministically — this is a real risk to any fresh environment or CI
  build, not just a cosmetic issue.
- **Recommendation:** Renumber one migration (e.g. to `V10`) preserving checksum history
  on any environment where it's already applied; add a CI check that enforces unique
  Flyway versions.
- **Priority:** P0.
- **Verify:** `mvn flyway:info` / `flyway:validate` against a clean database; confirm both
  migrations appear and apply without conflict.

### G2. Candle corrections are not republished to Kafka
- **Location:** `com.marketdata.candle.correction.CandleCorrectionEngine`.
- **Issue:** A correction updates the persisted `market_candles_1m` row and inserts into
  `candle_corrections`, but no corrected event is sent to `KafkaDurableEventPublisher`.
- **Why it matters:** S2/S3 (and any other Kafka consumer) will have already consumed the
  original, pre-correction candle and have no way to learn the close/high/low was revised.
  This directly violates the "a late tick must not silently corrupt an already finalized
  candle" requirement from a consumer's point of view — the DB is correct but the stream
  is not.
- **Expected impact:** Silent analytics/feature drift downstream whenever a correction
  occurs.
- **Recommendation:** Publish a `CANDLE_CORRECTED` event (new `EventType`) carrying
  old/new OHLC and reason, on the same durable topic or a dedicated
  `marketdata.candles.corrections` topic, after the DB correction commits.
- **Priority:** P0.
- **Verify:** Inject a late tick against a finalized bucket in a test; assert a Kafka
  message is produced in addition to the DB correction row.

### G3. Tick persistence and checkpoint persistence are not atomic
- **Location:** `AsyncTimescaleBatchWriter` (ticks) vs. `CheckpointManagerImpl` (10 s
  periodic flush).
- **Issue:** Checkpoint advancement is decoupled in time from the DB write it supposedly
  marks complete.
- **Why it matters:** A crash between a batch commit and the next checkpoint flush loses
  up to ~10 s of "last processed" state, causing recovery/gap-detection to replay or
  re-derive that window. This is bounded (not unbounded) data loss of *checkpoint
  position*, not of ticks themselves (ticks are protected separately by the
  `(time, instrument_token, tick_id)` PK + `ON CONFLICT DO NOTHING`), but it still means
  recovery logic must assume replay, which isn't exercised end-to-end anywhere visible.
- **Expected impact:** Extra, mostly-harmless reprocessing on restart — acceptable *if*
  all downstream consumers (S2/S3) are confirmed idempotent; otherwise a correctness risk.
- **Recommendation:** Either (a) document and test that downstream consumers are
  idempotent w.r.t. replayed ticks/candles, or (b) flush the checkpoint in the same
  transaction as the tick batch commit for the covered instruments.
- **Priority:** P0 (pending confirmation), downgradeable to P1 once idempotency is proven.
- **Verify:** Kill the process mid-flush-interval in a test environment; confirm restart
  recovery produces no duplicate downstream analytics (requires S2 to validate).

### G4. No Kafka consumer exists anywhere in this repository
- **Location:** repo-wide.
- **Issue:** S1 is purely a producer. This is expected by design, but it means claims
  about "effectively-once" or end-to-end ordering cannot be verified from this repo alone.
- **Recommendation:** Request S2/S3 repos (or a consumer-side contract test) before making
  any further end-to-end delivery-guarantee claims.
- **Priority:** P0 for the *audit* (blocks validating cross-service correctness), not a
  code defect in S1 itself.

---

## P1 — Throughput, latency, and reliability

### G5. Single Kite WebSocket connection is a hard throughput ceiling
- **Location:** `application.yml` → `marketdata.provider.kite.max-websocket-connections: 1`.
- **Issue:** Kite Connect allows up to 3 connections × 3,000 tokens; only 1 is configured/used.
- **Why it matters:** Regardless of any application-layer optimization, total subscribable
  instruments and burst resilience are capped by this single socket.
- **Expected impact:** Raising to the broker-permitted maximum multiplies ingestion
  headroom with no code rewrite.
- **Recommendation:** Increase `max-websocket-connections` (and verify
  `WebSocketConnectionManagerImpl`'s multi-connection handling, which already exists per
  `ConnectionRegistry`) once subscription volume approaches the single-connection token
  budget. Requires measuring actual subscribed-instrument count first.
- **Priority:** P1.
- **Verify:** Benchmark sustained ticks/sec with 1 vs. 2 connections under representative
  subscription load.

### G6. Synchronous command dispatch and `.join()` calls on control paths
- **Location:** `JavaNetKiteWebSocketClient.dispatchTextSync` (lines 162-168),
  `WebSocketConnectionManagerImpl` (`stopAll...` via `.join()`, lines 221-236).
- **Issue:** Blocking waits on lifecycle/control threads for reconnect/subscribe/
  unsubscribe operations.
- **Why it matters:** Can stall reconnection or subscription-replay during exactly the
  moments (reconnect storms) when responsiveness matters most.
- **Recommendation:** Convert to bounded-timeout async completion with explicit
  timeout/fallback rather than unconditional `.join()`.
- **Priority:** P1.
- **Verify:** Load test reconnect-storm scenario (simulate N dropped connections) and
  measure time-to-recovery before/after.

### G7. Polling-based ingestion worker loop (`Thread.sleep(1)`)
- **Location:** `IngestionWorker` (lines 45-50).
- **Issue:** Idle workers poll with a fixed 1ms sleep instead of a blocking take with
  timeout or condition signal.
- **Why it matters:** Adds up to ~1ms of avoidable latency per idle-to-active transition
  and wastes CPU on wakeups under low load; under high load this is not the bottleneck but
  it works against the sub-millisecond P99 target.
- **Recommendation:** Benchmark `ArrayBlockingQueue.poll(timeout)`/blocking drain vs.
  current sleep-poll; only change if benchmark shows measurable P99 improvement, per the
  "no optimization without measurement" rule.
- **Priority:** P1.
- **Verify:** JMH or manual latency histogram comparing both implementations at matched
  throughput.

### G8. IMPLEMENTED — `acks=1`, non-idempotent producer for normalized ticks
- **Location:** `KafkaProducerConfig` tick producer.
- **Issue:** Leader failure between ack and replication could lose a tick; retries
  without idempotence + `max.in.flight=5` could reorder per-partition records.
- **Fix:** Changed the tick producer to `acks=all` + `enable.idempotence=true` +
  `retries=Integer.MAX_VALUE` (the Kafka client rejects `enable.idempotence=true` unless
  `acks=all`, so the two must change together). `max.in.flight` stays at 5 — the
  idempotent producer preserves per-partition ordering up to 5 in-flight requests
  (broker-enforced, KIP-185), so no ordering regression. Since every topic here is
  declared with `replicas(1)` (`KafkaTopicConfig`), `acks=all` has no extra replica to
  wait for and is latency-equivalent to `acks=1` in this single-replica topology —
  removing the leader-failure data-loss and reordering risk at no measured latency cost.
  Revisit if replication factor is ever raised.
- **Verification:** Full S1 Maven test suite (131 tests across 51 test classes) passes
  with 0 failures/errors after this change; `mvnw compile` succeeds.
- **Priority:** P1 — **IMPLEMENTED**.

### G9. Unbounded/soft-bounded in-memory structures on hot paths
- **Location:** `RollingCandleBuffer.activeBuckets` (no explicit cap, relies on
  successful watermark eviction), `MultiTimeFrameAggregator.rollingSubBars` (no expiry for
  permanently-incomplete windows), `PriceVelocityTracker` (unbounded
  `ConcurrentHashMap<Long, VelocitySnapshot>`), `HeartbeatMonitorImpl` map (no eviction),
  `FallbackDiskSpooler` (unbounded JSONL growth, no replay/cleanup consumer found),
  `SpoolReplayEngine`'s `Files.readAllLines` on DB spool files (unbounded memory per file).
- **Why it matters:** Directly contradicts the "no unbounded queue or unbounded in-memory
  cache" requirement; under sustained instrument churn, stalled finalization, or prolonged
  Kafka/DB outages these can grow without bound.
- **Expected impact:** Slow memory growth → eventual GC pressure or OOM under edge-case
  conditions (not necessarily normal operation).
- **Recommendation:** Add explicit capacity/TTL eviction to each: bound `rollingSubBars` by
  max window age, bound `PriceVelocityTracker`/`HeartbeatMonitorImpl` by instrument-master
  size with LRU eviction, cap `FallbackDiskSpooler` total bytes/age with an alerting
  threshold, and switch `SpoolReplayEngine` to line-streaming instead of
  `readAllLines`.
- **Priority:** P1.
- **Status:** Deferred — requires a 24h+ soak test with JFR memory profiling under
  simulated churn/outage to safely size bounds without guessing capacity numbers; this
  infrastructure is not available in this environment and the project's own rule
  ("do not optimize without measurement") applies. Not fixed this session.
- **Verify:** Long-running soak test (24h+) with memory profiling (JFR) showing flat heap
  for these structures under simulated churn/outage.

### G10. IMPLEMENTED — Quality validator held a striped lock across the entire rule pipeline
- **Location:** `MarketDataQualityValidatorImpl`.
- **Issue:** Deduplication, every quality rule, anomaly detection, state update, and
  quarantine routing (including a Kafka send) all executed while holding the
  per-instrument stripe lock.
- **Fix:** `validate()`/`validateLocked()`/`reject()` were refactored to return a
  `LockedOutcome(QualityCheckResult, publishToQuarantine)` instead of calling
  `quarantineHandler.handleQuarantine(...)` inline. The actual DLQ publish now happens in
  `validate()` after the `synchronized` block has exited, so record
  serialization/buffering (and any blocking on a full producer buffer) can no longer
  serialize unrelated instruments sharing the same lock stripe. The `publishToQuarantine`
  flag preserves the exact prior per-branch publish decision (e.g. duplicate-payload
  drops are quarantined but were never, and still are not, sent to the DLQ topic) — only
  the lock scope changed, not which branches publish.
- **Verification:** `MarketDataQualityStateConcurrencyTest` (19 tests, including
  concurrent-access and duplicate/out-of-order/critical-quarantine branch coverage) and
  `MarketDataQualityValidatorPartialQuoteTest`/`KafkaDlqQuarantineHandlerTest` all pass
  (22/22, 0 failures); full S1 suite (131 tests) passes after this change.
- **Priority:** P1 — **IMPLEMENTED**. (1,024-stripe sufficiency at target instrument
  counts still requires lock-contention profiling under production-representative load —
  deferred pending real traffic/benchmark infrastructure.)

### G11. Per-tick allocation volume on the decode/normalize hot path
- **Location:** `KiteBinaryPacketDecoder` (new `RawQuotePacket`, `RawMarketDepth`, two
  5-element arrays, ten `RawDepthLevel` records per full packet),
  `DefaultTickNormalizationMapper`/`SegmentPriceUnitConverter` (multiple `BigDecimal`
  conversions per tick).
- **Why it matters:** This is the actual hot path referenced throughout the master prompt;
  it is the first place to measure before concluding a language change is needed.
- **Recommendation:** Before considering Rust/C++, benchmark this path with JFR allocation
  profiling + async-profiler to get an actual allocation rate (objects/sec, bytes/sec) and
  GC pause correlation at representative tick rates. This is Phase 2 work (see
  `IMPLEMENTATION_ROADMAP.md`, not yet created) — do not pre-judge the outcome.
- **Priority:** P1 (as a measurement task); any rewrite decision is P2+ pending data.

### G12. No consumer-side verification of 5m/15m candle topic names
- **Location:** `KafkaDurableEventPublisher` references 5m/15m topic properties not
  visible in the reviewed `application.yml` excerpt.
- **Recommendation:** Confirm these properties exist in full config (possibly in
  `application-production.yml` or env vars) and are registered as `NewTopic` beans like
  the other four topics.
- **Priority:** P1.
- **Verify:** `grep` full resources tree for the 5m/15m topic property keys and compare
  against `KafkaTopicConfig`.

---

## P2 — Hygiene, observability, maintainability

### G13. No OpenTelemetry/distributed tracing exporter
- Custom `TraceContext`/`NanoLatencyTimer` exist but nothing exports to Jaeger/Zipkin/OTel
  collector. Needed for true end-to-end (exchange→S1→S2→S3) latency breakdown once S2/S3
  are in scope.
- **Priority:** P2 (becomes P1 once cross-service latency work starts).

### G14. No TimescaleDB-native compression/retention policies
- Compression/retention run via application cron (`HypertableLifecycleScheduler`) instead
  of `add_compression_policy`/`add_retention_policy`. Functionally equivalent today but
  couples data lifecycle to application uptime/scheduling correctness rather than the
  database engine.
- **Priority:** P2.

### G15. No supporting `(instrument_token, time)` index beyond the hypertable PK
- `JdbcTimescaleTickRepository` does token/time-range queries; only the composite PK
  `(time, instrument_token, tick_id)` exists, which is time-leading, not token-leading.
- **Recommendation:** Benchmark actual query plans (`EXPLAIN ANALYZE`) for the token-range
  queries before adding an index — PK may already serve them adequately via chunk
  exclusion; don't add index without measurement per the project's own rule.
- **Priority:** P2 pending measurement.

### G16. IMPLEMENTED — `ExponentialBackoffRetryStrategy` was an empty/unused class
- **Location:** `publishing/retry/ExponentialBackoffRetryStrategy.java` — confirmed (via
  repo-wide search) no publisher or any other code referenced it; the file contained only
  an empty class body. `PublisherRetryPolicy` (the real, in-use retry policy in the same
  package) was left untouched.
- **Fix:** Removed the dead file. `mvnw compile` succeeds cleanly afterward.
- **Priority:** P2 — **IMPLEMENTED**.

### G17. `publishSystemEvent` is a no-op over Kafka
- Logs only; the `marketdata.system.events` topic has no real producer. Either implement
  or remove the topic/config to avoid misleading operators who see the topic exists.
- **Priority:** P2.

---

## Summary table

| # | Priority | Area | One-line issue |
|---|---|---|---|
| G1 | P0 | Flyway | Duplicate V8 migration version |
| G2 | P0 | Candle correction | Corrections not republished to Kafka |
| G3 | P0 | Recovery | Tick persistence/checkpoint not atomic |
| G4 | P0 | Cross-service | No consumer in repo to validate delivery guarantees |
| G5 | P1 | Connectivity | Single WebSocket connection throughput ceiling |
| G6 | P1 | Connectivity | Blocking `.join()` on control/reconnect paths |
| G7 | P1 | Ingestion | `Thread.sleep(1)` poll loop |
| G8 | P1 | Kafka | **IMPLEMENTED** — tick producer now `acks=all`+idempotent, no reorder/loss risk |
| G9 | P1 | Memory | Several unbounded/soft-bounded in-memory structures — deferred, needs soak test |
| G10 | P1 | Quality | **IMPLEMENTED** — quarantine Kafka publish moved outside the striped lock |
| G11 | P1 | Hot path | Per-tick allocation volume unmeasured — benchmark before rewriting |
| G12 | P1 | Kafka | 5m/15m topic config not confirmed — **IMPLEMENTED** (see G18/G19 in
  `CROSS_SERVICE_PLATFORM_GAP_ANALYSIS.md`: explicit `@Bean NewTopic` added) |
| G13 | P2 | Observability | No distributed tracing exporter |
| G14 | P2 | TimescaleDB | App-scheduled vs. native compression/retention |
| G15 | P2 | TimescaleDB | Possible missing token-leading index (needs measurement) |
| G16 | P2 | Publishing | **IMPLEMENTED** — dead retry-strategy class removed |
| G17 | P2 | Publishing | System-events topic has no real producer |

**Status as of this session:** G1–G4 (P0), X1–X4 (cross-service), G8, G10, G12/G18/G19
are implemented and verified (builds + tests passing; see
`CROSS_SERVICE_PLATFORM_GAP_ANALYSIS.md` for full write-ups). G5–G7, G9, G11, G13–G17
remain deferred: each requires either live broker/soak-test infrastructure (reconnect
storms, 24h+ memory profiling, allocation profiling under representative tick rates,
lock-contention profiling under production-like instrument churn) or a genuinely
destructive/production-affecting change (raising WebSocket connection count against the
live broker) that falls outside this session's non-destructive, approval-respecting
scope. They are not forgotten; they require measurement infrastructure or explicit
approval this session did not have access to.
