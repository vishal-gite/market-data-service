# Implementation Status

**Last reconciled:** this documentation pass, against
`docs/archive/service-1-phase5/EXECUTION_TRACKER.md` (the authoritative
historical execution record) and direct source inspection. Status values:
**RUNTIME VERIFIED** (exercised against real infrastructure) >
**CODE-LEVEL VERIFIED** (implemented + unit/integration tested, not yet proven
against live Docker infra) > **IMPLEMENTED** (present, minimally tested) >
**NOT STARTED** / **DEFERRED** / **BLOCKED**.

## Live market data pipeline

| Capability | Status | Notes |
|---|---|---|
| Kite Connect WebSocket ingestion, auth, decoding | RUNTIME VERIFIED | Primary live broker. See [`../03-data-providers/KITE_CONNECT_INTEGRATION.md`](../03-data-providers/KITE_CONNECT_INTEGRATION.md). |
| DhanHQ / Angel One live feeds | IMPLEMENTED (code-level) | Present in the shared provider abstraction; activation policy is intentionally single-live-broker (`LiveMarketDataProvider`) — see [`PROVIDER_CAPABILITY_MATRIX.md`](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md). |
| Canonical instrument resolution, dedup, quality validation | RUNTIME VERIFIED | Core pipeline, exercised through full regression and live-session testing in earlier phases. |
| 1m/5m/15m candle aggregation | RUNTIME VERIFIED | Pre-existing, production-stable. |
| 3m/10m/30m/1h/1d candle derivation (bounded Flink) | RUNTIME VERIFIED | `SessionAwareTimeframeDerivationEngine` + `DatasetDerivationJob`; real Flink-cluster submission reached `FINISHED` against live Iceberg/Garage (empty-result path only — see Known Limitations). |
| TimescaleDB persistence, Redis quote cache | RUNTIME VERIFIED | |

## Corrections and reconciliation

| Capability | Status | Notes |
|---|---|---|
| Transactional outbox for correction publication (rem-4.1) | RUNTIME VERIFIED | `candle_correction_outbox` (V25), at-least-once via stable `correctionId`. |
| Provider-aware identity (rem-4.2) | CODE-LEVEL VERIFIED | Hardcoded `ProviderName.KITE` removed from shared paths; `LiveMarketDataProvider` is now the single seam. |
| Authoritative candle selection (rem-4.3) | RUNTIME VERIFIED | `IcebergRowDeltaWriter.replace()` — sequence-based selection, explicit ambiguity exceptions, stale-write rejection. |
| RowDelta hardening — durable op identity, conflict validation (rem-4.4) | RUNTIME VERIFIED | Proven under real 2-thread concurrency test. |
| Stale-partition non-consecutive-duplicate dedup, A-B-A (rem-4.5) | RUNTIME VERIFIED | Found and fixed a real bug (`V26` ledger table) during this work. |
| Kafka correction-event consumer + reprocessing scheduler (Batch 5.3) | CODE-LEVEL VERIFIED | Not yet proven against a live Kafka/Flink pair end-to-end. |
| Iceberg maintenance: compaction, RewriteManifests, ExpireSnapshots | CODE-LEVEL VERIFIED | `ExpireSnapshots` disabled by default (opt-in), per mandate. |

## Dataset platform (Batch 5.2–5.7)

| Capability | Status | Notes |
|---|---|---|
| Research dataset assembly/versioning/publication | CODE-LEVEL VERIFIED | Core model predates this tracker; Kafka publication + discovery API closed this effort. |
| `marketdata.historical.research-dataset-revision` topic | CODE-LEVEL VERIFIED | Config-provisioned; not independently re-confirmed via `kafka-topics.sh --list` after app redeploy. |
| Bounded Iceberg historical query API | CODE-LEVEL VERIFIED | Snapshot-pinned, revision-specific; no dedicated controller-level MockMvc test yet. |
| Asynchronous Parquet export + Garage upload + presigned URL | CODE-LEVEL VERIFIED (Garage presigned-URL mechanism independently RUNTIME VERIFIED via direct boto3 test) | App's own `ParquetExportClient` Java code path not yet exercised live end-to-end. |
| Lineage API + Micrometer observability (Batch 5.7) | CODE-LEVEL VERIFIED | Consumer-lag wiring is code-complete; no live lag value sampled yet (no Docker Kafka traffic in that pass). |

## Part 2, Batch 6 — Trading calendar/session correctness and timestamp fidelity (migration V42)

| Capability | Status | Notes |
|---|---|---|
| `EARLY_CLOSURE` vs. `MUHURAT` special-session-type-aware window resolution (Task 2.9) | CODE-LEVEL VERIFIED | `SpecialSessionType`, `MarketSessionResolver`, `TradingCalendarServiceImpl.getSessionWindow()`; first-ever unit coverage added this batch (`MarketSessionResolverTest`, `TradingCalendarServiceImplTest`). Closes KI-17. |
| `JdbcTradingCalendarRepository` `session_type` persistence, null-`preOpenStart` handling | CODE-LEVEL VERIFIED | New `JdbcTradingCalendarRepositoryIntegrationTest` (Testcontainers-based); did not execute at runtime this session (Docker-Desktop/Testcontainers Java-client npipe connectivity issue — Docker CLI itself functional). Closes KI-56 (a genuine `NullPointerException` found and fixed on both the save and read paths). |
| Distinct exchange vs. last-traded timestamp preservation (Task 2.17) | CODE-LEVEL VERIFIED | `KiteBinaryPacketDecoder.parseFullPacket()` no longer collapses the two wire fields; `NormalizedTick`/`TickEntity`/`JdbcTimescaleTickRepository` carry `lastTradedTimestamp` through to `market_ticks.last_traded_timestamp` (`V42`, additive, nullable). Pre-existing fallback behavior (missing exchange timestamp → last-traded time) unchanged. Closes KI-55. |
| Full main-module regression suite | RUNTIME VERIFIED | 849 tests, 0 failures, 0 errors, 1 pre-existing skip, `BUILD SUCCESS`. |
| Flink-datalake module | NOT APPLICABLE | No references to the changed tables/fields found in `flink-datalake`; module is independent of this batch's changes and was not re-run. |

## Part 2, Batch 7 — Market-depth archival durability and provider-capability documentation

| Capability | Status | Notes |
|---|---|---|
| Market-depth provider/normalization/persistence/Kafka/validation pipeline (Kite only) | RETAIN (pre-existing, verified sound this batch) | `KiteBinaryPacketDecoder.parseFullPacket()` → `DepthNormalizationMapper` → `NormalizedTick.marketDepth` (nullable `OrderBookDepth`) → `market_ticks.market_depth` (JSONB) → `marketdata.ticks.normalized`; `MarketDepthIntegrityRule` validates. No genuine gap found; see `FIELD_MAPPING_REFERENCE.md`/`PROVIDER_CAPABILITY_MATRIX.md`, which already correctly document 5-level Kite depth, zero Angel One/Dhan Java-side depth decoding, and that depth levels never carry individual order identity. |
| Configurable depth capture scope (instrument/strike/expiry selection, subscription-mode tiers) | RETAIN (pre-existing, verified sufficient this batch) | `marketdata.subscription.rust-sidecar.selection.*` (`application.yml`) already implements adaptive, bounded, anti-churn-protected per-tier subscription-mode selection (including `FULL`/depth-capturing tiers) — fully satisfies the mandate's capture/retention-policy requirement without further changes. |
| Remote archive promotion for `market_ticks` (incl. `market_depth`) cold-storage archives | IMPLEMENTED, CODE-LEVEL VERIFIED | New `GarageRemoteArchivePromoter`/`GarageS3ClientConfig` (off by default, `marketdata.archive.remote.enabled`), new `ArchiveManifestRepository.findPendingRemotePromotion()`, new `HypertableLifecycleScheduler` step 2a. Closes KI-57 — previously, no manifest could ever reach `VERIFIED`, so the 30-day TimescaleDB retention-drop gate could never fire (fail-safe, but no actual off-box durability existed). Verified via `GarageRemoteArchivePromoterTest` (mocked `S3Client`), `HypertableLifecycleSchedulerTest`, and `ArchiveManifestRepositoryPostgresTest` (real embedded-Postgres, full V19-V42 migration chain). Not runtime-verified against a live Garage container this session. |
| Historical depth access for Service 2/Service 3 | RETAIN (pre-existing, no new gap found) | Existing bounded Iceberg historical query API, `HistoricalStreamReplayEngine`, and `InMemoryMarketObservationProvider` already expose persisted ticks (including `market_depth` where captured) through the existing historical-access mechanisms; this batch introduces no new general-purpose research API (per mandate section 10) since none was found to be missing. |
| Full main-module regression suite | RUNTIME VERIFIED | 859 tests, 0 failures, 0 errors, 1 pre-existing skip, `BUILD SUCCESS` (up from 849 — 10 new tests added this batch). |
| Flink-datalake module | NOT APPLICABLE | No tick/depth archival exists in `flink-datalake` (candle-only Iceberg archival, unaffected by this batch); module not re-run. |



- A **populated-data** runtime pass of the bounded derivation job (real archived
  ticks producing real multi-timeframe OHLCV output on a live cluster) has not
  been performed — only the empty-result path was exercised live.
- The Spring app's own `FlinkRestClient`/orchestration code path has not
  itself submitted a job to a live cluster (only the equivalent Flink CLI path
  has, hitting the same REST API).
- `JdbcExportJobRepositoryPostgresTest` contains zero `@Test` methods — not a
  passing/failing test, an empty test file. Do not read "0 failures" here as
  "verified."
- Rust sidecar market-data decoder: library verified, **sidecar integration not
  built** (see `docs/archive/S1_RUST_DATA_PLANE.md`) — the live pipeline runs
  entirely in the JVM today; no Rust process is part of the production path.
- `GarageRemoteArchivePromoter` (Batch 7) has not been exercised against a live
  Garage/S3-compatible container — only unit-tested against a mocked `S3Client`.
  No live Garage credentials/container were available in this session.

See [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
and [`../11-knowledge-base/KNOWN_LIMITATIONS.md`](../11-knowledge-base/KNOWN_LIMITATIONS.md)
for the full register.
