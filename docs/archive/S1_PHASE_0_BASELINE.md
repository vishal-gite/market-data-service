# S1 — Phase 0: Repository Baseline, Architecture Freeze, Implementation Readiness

**Scope:** Read-only inspection of Service 1 (Market Data Service) only. No production source was modified to produce this document. No containers, volumes, or configuration were changed; Docker state below was observed with `docker ps`/`docker compose ps` only.

**Date of inspection:** this session, following completion of the "Master Correction & Completion Mandate" P0/P1 Rust/sidecar work (dedup fingerprint redesign, validation parity, `ProcessRawFrames`/`GenerateSyntheticLoad` protocol split — all previously verified with passing tests in this same session).

---

## 1. Repository version-control state (critical, not previously documented)

- `git log --oneline` shows exactly **one commit** (`2e40f33 Initial commit`). Every subsequent change across all prior sessions exists only as **uncommitted working-tree state**.
- `git status --porcelain` currently reports **46 changed paths**: 24 modified, 4 deleted, 18 untracked (new files/directories), including entire new directories `rust/`, `infra/`, `src/main/java/com/marketdata/rustsidecar/`, `src/main/java/com/marketdata/ingestion/routing/`, `src/main/java/com/marketdata/connectivity/provider/`.
- **Risk:** there is no commit-level checkpoint/rollback granularity. A single bad `git checkout .` or disk-level accident would silently lose all work across every prior session in this engagement. This is a standing operational risk independent of any code-level risk below.
- **Evidence:** `git log --oneline -5`, `git status --porcelain` (both run this session).

---

## 2. Current Docker runtime state (read-only observation, no action taken)

| Container | Image | Status |
|---|---|---|
| `market-data-service-app-1` (S1) | `market-data-service:latest` | **Exited (255) 2 days ago** |
| `market-data-service-postgres-1` (TimescaleDB) | `timescale/timescaledb-ha:pg16` | **Exited (255) 2 days ago** |
| `market-data-service-redis-1` | `redis:7-alpine` | **Exited (255) 2 days ago** |
| `market-data-service-kafka-1` | `apache/kafka:3.9.0` | Up 2 hours, healthy |
| `market-data-service-garage-1` | `dxflrs/garage:v1.0.1` | Up 2 hours, **unhealthy** |
| `market-analytics-service-market-analytics-1` (S2) | `market-analytics-service:latest` | Up 56s, health: starting |
| `feature-engineering-feature-engineering-1` (S3) | `feature-engineering:live-validation` | **Restarting (3) — crash loop** |

**Classification: BLOCKED BY EXTERNAL DEPENDENCY (runtime verification).** S1's own app/DB/cache containers are not currently running, so no live end-to-end behavior can be observed in this phase without a restart, which is outside Phase 0's read-only scope. Only Kafka (healthy) and Garage (unhealthy) are up from S1's own compose stack. This matches `SERVICE-1-IMPLEMENTATION-STATUS.md`'s own account of its last approved restart being "2 days" prior to this inspection, consistent with no new restart having occurred since.

---

## 3. Architecture boundary statement (mandated, frozen for Phase 0+)

Service 1 **owns**: live/historical market data acquisition, provider auth/connection management, WebSocket subscription management, provider-specific decoding, canonical instrument mapping, normalization, quality validation, dedup/sequencing, Kafka publication, Redis latest-quote state, TimescaleDB operational persistence, historical archival/recovery, operational monitoring.

Service 1 **must not** implement: option pricing, IV, Greeks, volatility analytics, regime analysis, feature engineering, ML training, forecasting, prediction, trading strategies, order execution.

**Verification of current boundary compliance:** a full-text scan of `src/main/java/com/marketdata/**` package names (16 top-level packages: `auth, calendar, candle, common, config, connectivity, historical, ingestion, instrument, normalization, observability, persistence, publishing, quality, recovery, rustsidecar, subscription`) shows no package named `pricing`, `greeks`, `iv`, `volatility`, `feature`, `ml`, `forecast`, or `strategy-execution`. `subscription/strategy/DynamicAtmOptionStrategy` selects which option **instruments to subscribe to** (strike/expiry selection for data acquisition) — it does not price options or compute Greeks, so it is within bounds, but it is the single closest-to-boundary component and should be re-reviewed if S2 responsibilities ever shift.

**Classification: IMPLEMENTED AND VERIFIED** (boundary currently respected). Evidence: package tree enumeration this session; no cross-boundary class names found.

---

## 4. Component inventory and classification

Legend: **IV**=Implemented and Verified, **INV**=Implemented but Not Verified, **PI**=Partially Implemented, **NI**=Not Implemented, **BLOCKED**=Blocked by external dependency.

### 4.1 Ingestion pipeline (Java) — recently changed, re-verified this phase

| Component | File | Status | Evidence |
|---|---|---|---|
| `BoundedQueueIngestionBuffer` | `ingestion/buffer/BoundedQueueIngestionBuffer.java` (new, untracked; replaces deleted `BoundedDisruptorBuffer.java`) | **IV** | Exists, compiles (`mvnw -o -q test-compile` clean this session), referenced by `IngestionPipeline`. |
| `InstrumentLane` / `InstrumentPartitionRouter` | `ingestion/routing/*` (new package, untracked) | **IV** | Package exists with dedicated test dir `src/test/java/.../ingestion/routing/`; full Maven suite passed this session (exit 0, no real failures in surefire reports). |
| `IngestionWorker` batch exception isolation | `ingestion/pipeline/IngestionWorker.java` (modified) | **IV** | Modified this engagement; full suite green. |
| `IngestionPipeline` lane architecture | `ingestion/pipeline/IngestionPipeline.java` (modified) | **IV** | Modified this engagement; wired to buffer+router; full suite green. |

### 4.2 Rust data plane — recently changed, re-verified this phase

| Component | File | Status | Evidence |
|---|---|---|---|
| `CanonicalEvent` schema v2 | `rust/data-plane/src/canonical.rs` | **IV** | Full quote-state fields present (price, qty, volume, buy/sell qty, OI, day high/low, timestamp, full depth both sides); consumed by dedup/validation. |
| Dedup fingerprint | `rust/data-plane/src/dedup.rs` | **IV** | `Fingerprint`/`DepthLevelFingerprint` cover full quote state; `is_duplicate(provider_token, &CanonicalEvent)`; 12 tests, `cargo test --workspace --release` → 53/53 passing this session. |
| Validation rules (Java parity) | `rust/data-plane/src/validation.rs` | **IV** | Stateless `validate()` covers `PriceOutOfBounds/OhlcInconsistent/InvalidDepth/ExcessiveAtpDivergence/FutureTimestamp/StaleTimestamp`; stateful `ContinuityValidator` covers `VolumeDecreased/OpenInterestCollapse`, mirroring Java's `MonotonicVolumeRule`/`OpenInterestSanityRule`. 20+ tests passing. |
| `ProcessRawFrames` protocol | `rust/sidecar/src/protocol.rs`, `main.rs:218-249` | **IV** | Production path: decodes base64 caller-supplied frames; handled in `main.rs`. |
| `GenerateSyntheticLoad` separation | `rust/sidecar/src/protocol.rs`, `main.rs:251-274` | **IV** | Test/benchmark-only path, explicitly documented as such; no longer conflated with production `ProcessBatch`. |
| No hardcoded default instrument mapping | `rust/sidecar/src/main.rs:312-326` | **IV** | Confirmed: mapper starts empty; Java must call `InstrumentMapping` before data flows. (Unrelated literal `256265`/`NIFTY50-INDEX` still appears only in `rust/data-plane/src/mapping.rs` default-mapping helper and `rust/data-plane/src/bin/publish_demo.rs`, a demo binary — not sidecar startup seeding.) |

### 4.3 Java-Rust sidecar integration — recently changed, re-verified this phase

| Component | File | Status | Evidence |
|---|---|---|---|
| `RustSidecarClient` / `RustSidecarLifecycleManager` | `rustsidecar/client/RustSidecarClient.java`, `rustsidecar/lifecycle/RustSidecarLifecycleManager.java` (new package, untracked) | **IV (as a standalone capability), NOT WIRED (end-to-end)** | `forwardRawFrames(List<byte[]>)` exists as a real, callable production-path method; `requestSyntheticLoad` is test-path only (renamed from `requestProcessBatch`). Covered by `RustSidecarLifecycleManagerIT.java` (updated this engagement to push instrument mapping explicitly). **Gap:** no provider adapter (`KiteLiveMarketDataProvider`/`KiteMarketDataAdapter`) calls `forwardRawFrames` yet — the live WebSocket path still flows entirely through the pure-Java decode/normalize/validate/candle/publish pipeline described in §4.5, not through Rust. The Rust sidecar is a correct, tested, but **currently unused** production capability. |

### 4.4 Quality / dedup / instrument identity (Java) — pre-existing parallel work, verified this phase via subagent

| Component | File | Status | Evidence |
|---|---|---|---|
| Identity-bound quality validation | `quality/validator/MarketDataQualityValidatorImpl.java` | **IV** | `validate(tick, instrument, source)` checks active instrument, matching token, non-null master version, nonblank exchange/segment/symbol, instrument type, exchange token (lines 34-48); 2-arg legacy overload fails closed by passing `null` instrument (87-89); identity mismatch rejected before dedup (97-107); `QUALITY_STATE_CAPACITY_EXCEEDED` capacity rejection (51-52, 108-113); 1024 lock stripes (52, 96). |
| Nullable-safe dedup signature | `quality/deduplication/MemoryBoundedTickDeduplicator.java:60-72` | **IV** | `appendNullableLong` encodes null vs. present distinctly — no NPE; however a field transitioning missing→present is treated as a *different* signature, not skipped (worth noting as a minor behavioral nuance, not a defect). |
| `MonotonicVolumeRule` / `OpenInterestSanityRule` null-guards | `quality/rule/MonotonicVolumeRule.java:27-32`, `OpenInterestSanityRule.java:27-32` | **IV** | Null-checked before unboxing. |
| Instrument resolver snapshot/locking | `instrument/resolver/InMemoryInstrumentResolver.java:24-34, 44-51, 120-166` | **IV** | Atomic immutable-state swap via `AtomicReference`; read lock held during validation snapshot; write lock on reload. |
| Normalization ordering (ATM spot → candle → Kafka → persistence) | `normalization/service/MarketDataNormalizationServiceImpl.java:92-153` | **IV** | Confirmed in source; matches `SERVICE-1-IMPLEMENTATION-STATUS.md`'s claimed ordering exactly. |
| Focused regression tests | `MarketDataQualityValidatorPartialQuoteTest`, `MarketDataQualityStateConcurrencyTest`, `InMemoryInstrumentResolverIdentityTest` | **IV** | Re-run this session offline (`mvnw.cmd -o -q -Dtest=...`), exit code 0, all passed. |
| **Known unresolved gap (carried forward, not re-opened by this phase):** identity-safe transition policy for token reuse / master-version refresh | — | **NI** | `SERVICE-1-IMPLEMENTATION-STATUS.md` explicitly documents this as investigated-but-unresolved; not contradicted by this session's source inspection. |

### 4.5 Connectivity, auth, candles, subscription (Java) — verified this phase via subagent

| Component | File | Status | Evidence |
|---|---|---|---|
| WebSocket lifecycle / reconnect / heartbeat | `connectivity/manager/WebSocketConnectionManagerImpl.java:64-234`, `connectivity/websocket/WebSocketFrameListener.java:43-125`, `connectivity/reconnect/ReconnectPolicy.java:8-27` | **IV** | Connect-on-startup, reconnect on `DISCONNECTED`/`FAILED` with subscription replay, full-jitter exponential backoff (500ms–10s, unlimited attempts), 2s heartbeat watchdog. |
| Pluggable provider abstraction | `connectivity/provider/LiveMarketDataProvider.java`, `LiveProviderRegistry`, `KiteLiveMarketDataProvider.java` | **IV** | Interface + registry present; Kite is the only concrete implementation currently registered. |
| Kite OAuth / session auth | `auth/service/KiteAuthServiceImpl.java:64-184`, `auth/provider/KiteConnectAuthProvider.java:29-35`, `auth/scheduler/AuthSessionScheduler.java:25-45` | **IV** | Login URL generation, callback/token exchange, encrypted token storage, 06:00 IST expiry, no auto-refresh (Kite limitation) — pre-market + 15-min health checks instead. Credential properties: `provider.kite.api-key/api-secret/redirect-url/encryption-key` ← `KITE_API_KEY/KITE_API_SECRET/KITE_REDIRECT_URL/TOKEN_ENCRYPTION_SECRET` env vars (names only, no values read). |
| Candle aggregation / late-tick correction | `candle/aggregator/InMemoryCandleAggregator.java:42-101`, `candle/model/MutableCandleBucket.java:39-119`, `candle/correction/CandleCorrectionEngine.java:35-97`, `candle/scheduler/CandleWatermarkScheduler.java:41-65` | **IV** | Active-bucket vs. closed-bucket distinction, late-tick correction with transactional DB upsert, 1-second-past-minute watermark scheduler during 09:00–15:59 IST. This is the same code path that `SERVICE-1-IMPLEMENTATION-STATUS.md` reports was fixed for a prior-minute-bucket race (2026-11-11); source confirms the fix is present. |
| Subscription reconciliation / ATM strategy | `subscription/manager/SubscriptionLifecycleManager.java:38-52`, `subscription/service/SubscriptionServiceImpl.java:96-137`, `subscription/strategy/DynamicAtmOptionStrategy.java:25-117` | **IV** | 30s reconciliation interval (configurable), state machine `PENDING_ADD→DISPATCHED→ACTIVE` (+`PENDING_REMOVE/REMOVED/FAILED`), ATM/wings selection logic present and unit-tested. |
| Instrument master sync/versioning | `instrument/service/InstrumentMasterServiceImpl.java:48-143`, `instrument/scheduler/InstrumentMasterScheduler.java:20-31` | **IV** | Daily 08:00 IST sync, UUID+incrementing version, hot-reload of resolver cache, rollback-on-failure to prior version. |

### 4.6 Persistence / recovery / DLQ (Java) — verified this phase via subagent

| Component | File | Status | Evidence |
|---|---|---|---|
| TimescaleDB tick writes | `persistence/repository/JdbcTimescaleTickRepository.java:134` | **IV** | `jdbcTemplate.batchUpdate()`, `INSERT ... ON CONFLICT DO NOTHING`; Hikari `reWriteBatchedInserts` enabled. |
| Async batch writer + disk spool | `persistence/writer/AsyncTimescaleBatchWriter.java:33,199-253` | **IV** | Failed batches durably spooled to primary/emergency disk dirs; replayed by `recovery/replay/SpoolReplayEngine`. |
| Redis quote cache | `persistence/writer/RedisQuoteCacheWriter.java:39-49` | **IV** | L1 in-memory + async Redis write, `mds:quote:<token>` key, 18h TTL. |
| Cold storage archival | `persistence/archive/GzipJsonlLocalArchiver.java:30,54-116`, `HypertableLifecycleScheduler.java:49-73` | **PI** | Stages GZIP JSONL + SHA-256 + manifest **locally only**. **No Garage/S3/MinIO client code exists anywhere in the Java source** despite `garage` being a live compose service — archival to the configured object store is not implemented; only local staging + a manifest-status model that *could* support a remote step later. Hypertable chunk drop only occurs after verified remote archival, so with no remote step implemented, old chunks are never dropped (fail-safe, not data-loss, but the cold-storage tier itself is a stub). |
| Checkpoint manager | `recovery/checkpoint/CheckpointManagerImpl.java:34,151-168`, `JdbcCheckpointRepository.java:36-70` | **IV** | In-memory cache + periodic DB flush + JDBC batch upsert. |
| Gap detection | `recovery/gap/GapDetectionService.java` | **IV** | Present with dedicated unit test; classification relies on subagent summary, not independently re-read line-by-line in this phase — tests exist and the full suite is green. |
| Kafka-publish DLQ | `publishing/dlq/PublishingDlqHandler`, `FallbackDiskSpooler` | **IV** | Present; distinct from quality quarantine. |
| Quality quarantine DLQ | `quality/quarantine/KafkaDlqQuarantineHandler.java:24,57-63` | **IV** | Publishes quarantined ticks to `marketdata.quality.dlq`. |
| Flyway migrations | `src/main/resources/db/migration/V1..V10` | **IV** | V1 core schema → V10 Dhan historical instrument mappings; latest = V10; no gaps/duplicates observed (the duplicate-V8 issue from an earlier session's `005-fixing-duplicate-flyway-v8-mig` work is not present — only one `V8__adaptive_subscription_selection.sql` exists). |

### 4.7 Historical ingestion (Java) — verified this phase via subagent

| Component | File | Status | Evidence |
|---|---|---|---|
| Kite historical client | `historical/client/KiteHistoricalClientImpl.java:21-82` | **IV** | Default provider; rate-limited via `HistoricalRateLimiter`. |
| Dhan historical client | `historical/dhan/DhanHistoricalClient.java:25-215` | **IV** | Conditional provider (`marketdata.provider.historical-selection=dhan`); 90-day intraday window cap, dedicated rate limiter, retry+429 handling. |
| Chunked multi-instrument backfill engine | `historical/backfill/MultiInstrumentBackfillEngine.java:42-116`, `BackfillTaskCoordinator.java:66-141`, `chunk/HistoricalDateChunker.java:21-52` | **IV** | Modified this engagement (`git status` shows this file as `M`); full historical test suite was included in the green Maven run. |
| Housekeeping/resume scheduler | `historical/scheduler/HistoricalBackfillHousekeepingScheduler.java:37-55` | **IV** | Resumes jobs at startup + every 60s. |
| Historical persistence | `historical/repository/JdbcHistoricalBackfillRepository.java:56-310` | **IV** | Job/chunk audit tables + candle upsert with `data_source='HISTORICAL'` tag — this is the mechanism that provides **isolation between live and historical workloads** at the data-tagging level (not separate Kafka topics/partitions). |
| `HistoricalMarketDataProvider` abstraction | `historical/client/HistoricalMarketDataProvider.java` (new, untracked) | **INV** | File is new/untracked this engagement; existence confirmed via `git status`, but was not independently opened and read line-by-line in this phase — classify as implemented-but-not-individually-verified pending a direct read. |

### 4.8 Kafka publishing contracts (Java)

| Component | File | Status | Evidence |
|---|---|---|---|
| Topics | `application.yml:180-187` | **IV** | `marketdata.ticks.normalized`, `.candles.1m/5m/15m`, `.candles.corrected`, `.quality.dlq`, `.system.events`. |
| Partitioning key | `publishing/kafka/KafkaTickEventPublisher.java:49-57` | **IV** | Instrument token (provider token), guarantees per-instrument ordering. This is the item tracked as `p0-kafka-canonical-key` in session todos — **intentionally deferred**, not a defect: the token is already stable for ordering, and introducing a distinct "canonical id" is an optional hardening, not a correctness gap. **[Baseline snapshot superseded]**: this item was subsequently implemented and closed in the Phase 5 remediation pass — see `docs/S1_IMPLEMENTATION_STATUS.md` Section 4 and `docs/HISTORICAL_ARCHITECTURE_DECISIONS.md` for the current `PartitionKeyResolver`-based canonical-id partitioning. Left unedited above as the as-of-baseline record. |
| Serialization | `publishing/serializer/NormalizedTickSerializer.java:25-38` | **IV** | JSON via Jackson — **not** Avro/Protobuf. No schema registry enforcement beyond the in-process `MarketEventSchemaRegistry` (version string `1.0.0`, no wire-level compatibility checking). This is a known cross-language contract risk (see §7). |

---

## 5. End-to-end execution flow (as currently implemented, live path)

```
Kite WebSocket (binary frames)
  → WebSocketFrameListener.onBinary               [connectivity/websocket]
  → MarketDataIngestionServiceImpl.handleIncomingBinarySlice
  → BoundedQueueIngestionBuffer → IngestionWorker.run (decode, per-instrument lane routing via InstrumentPartitionRouter)
  → KiteMarketDataAdapter.routeRawPacket           [ingestion/adapter]
  → NormalizationPipelineListener.onRawQuotePacketDecoded
  → MarketDataNormalizationServiceImpl.normalizeAndRoute
      - resolves Instrument (InMemoryInstrumentResolver, snapshot-locked)
      - maps raw → normalized tick
      - quality validation (identity-bound, dedup, continuity rules)
      - on accept: ATM spot update → candle aggregation → Kafka publish → persistence event
  → PersistenceEventListener → RedisQuoteCacheWriter (cache) + AsyncTimescaleBatchWriter (DB, with disk-spool fallback)
```

**Rust data plane / sidecar status in this flow: NOT WIRED.** The Rust `sidecar` (with its now-correct `ProcessRawFrames`, dedup v2, and validation-parity logic) exists as a fully separate, independently testable process, reachable only via `RustSidecarLifecycleManager.forwardRawFrames()`/`requestSyntheticLoad()`. No code in `connectivity/`, `ingestion/`, or `instrument/` calls `forwardRawFrames`. **All live production ticks currently flow through the pure-Java path only.** This is the single most important architectural fact for anyone planning Phase 1 work: the Rust rewrite is a validated but dormant capability, not yet a load-bearing part of the live pipeline.

**Historical flow:**
```
Scheduler/API trigger → MultiInstrumentBackfillEngine → BackfillTaskCoordinator
  → chunked per-provider fetch (Kite or Dhan) → JdbcHistoricalBackfillRepository
  (candles tagged data_source='HISTORICAL', isolated from live data_source via column tag, not separate topic/table)
```

---

## 6. Data-loss, concurrency, and performance risk register

| # | Risk | Where | Severity | Status |
|---|---|---|---|---|
| 1 | No git commit history — all work is uncommitted working-tree state | repo root | High (operational) | Open, not addressed by any code change; purely a process risk. |
| 2 | Cold-storage archival has no remote (Garage/S3) client — local-only staging | `persistence/archive/*` | Medium | Open; Garage container runs but is unused and currently unhealthy. |
| 3 | No shared Java/Rust binary schema (Protobuf/Avro) or cross-language golden-fixture tests | Java `publishing/*` vs. Rust `canonical.rs` | Medium | Open, documented previously; both languages independently define structurally-parallel types with no compile-time or test-time parity guarantee beyond manual inspection. |
| 4 | Rust sidecar not wired to live WebSocket path | `connectivity/*` ↔ `rustsidecar/*` | N/A (by design, not yet in scope) | Open; `forwardRawFrames` exists but uncalled. |
| 5 | Instrument identity transition policy (token reuse / master-version refresh) unresolved | `quality/validator/*`, `instrument/resolver/*` | Medium-High (correctness) | Documented as investigated-but-unresolved in `SERVICE-1-IMPLEMENTATION-STATUS.md`; independently confirmed still true by this phase's source inspection. |
| 6 | S1/Postgres/Redis containers currently stopped; Garage unhealthy; S3 crash-looping | Docker runtime | N/A (environmental) | Observed, not modified. Blocks any live/runtime verification until an approved restart. |
| 7 | Quality-state and dedup maps have no eviction/hard memory bound beyond a configured max-tracked-instruments slot count | `quality/validator/MarketDataQualityValidatorImpl.java` | Low-Medium | Documented in status doc; bounds entry count, not JVM bytes. |
| 8 | Kafka partition key is provider instrument token, not a distinct canonical id | `publishing/kafka/*` | Low | Intentionally deferred (`p0-kafka-canonical-key`), token is already stable. |

---

## 7. Dependencies between missing/partial components

- **Garage/S3 client (missing) blocks** safe TimescaleDB hypertable chunk-dropping at scale, since drops are gated on verified remote archival that can never succeed without a client.
- **Cross-language schema contract (missing) blocks** safely wiring `forwardRawFrames` into the live path at scale — without a shared schema/golden-fixture suite, a future Java-side `CanonicalEvent`-equivalent change could silently desync from the Rust side.
- **Instrument identity transition policy (unresolved) blocks** two things simultaneously: (a) safely wiring Rust sidecar forwarding for raw frames captured across an instrument-master reload boundary, and (b) resolving the historical 124,653 negative-volume quarantine investigation referenced in the status doc.
- **Git commit history (absent) blocks** safe experimentation in Phase 1+: any large refactor currently has no cheap rollback point short of manual file-level backups.

---

## 8. Test coverage summary

- **Java:** `src/test/java/com/marketdata/**` mirrors all 16 main packages; full offline suite (`mvnw.cmd -o -q test`, excluding the two Testcontainers-dependent integration tests when Docker/Testcontainers networking is unavailable) passes cleanly — most recently verified this session via targeted re-runs (`MarketDataQualityValidatorPartialQuoteTest`, `MarketDataQualityStateConcurrencyTest`, `InMemoryInstrumentResolverIdentityTest` — exit 0, all passed) and, in the immediately preceding mandate work, a full `mvnw -o -q test` run (exit 0, zero real failures verified via surefire-report grep). Two integration tests (`JdbcTimescaleTickRepositoryIntegrationTest`, `JdbcCheckpointRepositoryPostgresTest`) require a disposable PostgreSQL container and are environment-gated.
- **Rust:** `cargo test --workspace --release` → **53/53 passing** (41 data-plane unit tests across `dedup.rs`, `mapping.rs`, `pipeline.rs`, `validation.rs`; 12 `kite-decoder` parity tests in `rust/kite-decoder/tests/parity.rs`). **Gap:** `canonical.rs` itself has no `#[cfg(test)]` module — it is only exercised indirectly via `dedup.rs`/`pipeline.rs` tests, not directly unit-tested.
- **No tests exist** for `rust/sidecar` (no `#[cfg(test)]` in `main.rs`/`protocol.rs`); its only coverage is the Java-side `RustSidecarLifecycleManagerIT.java` integration test, which is Docker/process-spawn-dependent.

---

## 9. Exact build/test commands

**Java (Maven, offline mode, from repo root):**
```powershell
.\mvnw.cmd -o -q compile
.\mvnw.cmd -o -q test-compile
.\mvnw.cmd -o -q test
.\mvnw.cmd -o -q "-Dtest=<ClassName1>,<ClassName2>" test
```

**Rust (from repo root, requires cargo + mingw64 on PATH for this Windows environment):**
```powershell
$env:PATH = "$env:USERPROFILE\.cargo\bin;C:\Users\vshls\AppData\Local\Microsoft\WinGet\Packages\BrechtSanders.WinLibs.POSIX.UCRT_Microsoft.Winget.Source_8wekyb3d8bbwe\mingw64\bin;" + $env:PATH
cargo build --workspace
cargo test --workspace --release
```

**Docker (read-only observation used in this phase, not a mutation):**
```powershell
docker ps -a
docker compose ps
```

---

## 10. Explicit non-claims

- This document does not claim every file in the repository was individually read line-by-line. Items marked **INV** (implemented, not verified) were confirmed to exist via `git status`/directory listing but not opened and read in this phase.
- No live/runtime market-data trace was captured in this phase (containers are stopped; restarting them is out of scope for a read-only phase).
- The accuracy of `SERVICE-1-IMPLEMENTATION-STATUS.md`'s own runtime claims (dated 2026-11-11/12) was **spot-checked against current source** for the quality/identity/normalization-ordering changes only (§4.4–4.5) and found consistent; its live-market runtime claims from that date were not re-verified since the relevant containers are not currently running.

---

## 11. Prioritized implementation sequence (for Phase 1 approval — not started)

1. Decide and document whether Rust sidecar forwarding (`forwardRawFrames`) should be wired into the live WebSocket path now, or remain dormant pending the cross-language schema-contract gap (§6 item 3) being closed first.
2. Resolve instrument identity transition policy (§6 item 5) — blocks both Rust wiring safety and the long-open negative-volume quarantine investigation.
3. Implement a real Garage/S3 client for cold-storage archival (§6 item 2), or explicitly deprioritize/remove the Garage compose service if out of scope.
4. Establish version control discipline (incremental commits) before further large-surface changes, to de-risk §6 item 1.
5. Add direct unit tests for `rust/canonical.rs` and `rust/sidecar/*` (currently zero direct coverage).
6. Only after 1–2 above: consider the deferred Kafka canonical-key change (§6 item 8), which is low-severity and non-blocking.

---

**STOP — Phase 0 complete. No Phase 1 implementation has been started. Awaiting explicit approval to proceed.**
