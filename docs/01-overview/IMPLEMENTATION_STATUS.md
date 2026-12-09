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

## Part 2, Batch 8 — Rolling-option historical archival consumer and depth-archival gap closure (closes KI-50)

| Capability | Status | Notes |
|---|---|---|
| Rolling-option Flink/Iceberg archival consumer | IMPLEMENTED, CODE-LEVEL VERIFIED | New `RollingOptionArchiveJob` in `flink-datalake` (separate Flink application from `DataLakeArchiveJob`, submitted via an explicit `-c` main-class override against the same shaded jar — see the new `flink-datalake-rolling-option-job-submit` docker-compose service). Consumes `marketdata.historical.rolling-option-archive`, flattens each chunk's `List<RollingOptionObservation>` into one row per observation (`RollingOptionArchiveRecordDeserializationSchema`), independently re-validates each (`RollingOptionRecordValidator` — correctly treats nullable financial fields as "not requested", never rejects them), and writes to a new, separate Iceberg table `historical.rolling_option_observations` (`RollingOptionIcebergSchema`, daily-partitioned on `observation_time`). Invalid observations route individually to a new `marketdata.historical.rolling-option-archive.dlq` topic without discarding valid siblings in the same chunk. Closes KI-50. |
| Exact-contract vs. rolling-series identity separation | RETAIN (pre-existing design) + EXTENDED | `dataset_category`/`rolling_series_id` fields are preserved end-to-end into the new Iceberg table, which is physically separate from `historical.candles` — a downstream reader can never conflate the two. `actual_strike` (provider-resolved absolute strike, nullable) remains distinct from `strike_label` (the rolling relative-strike selection rule) at every layer. |
| Rolling-option archive/DLQ Kafka topic provisioning | FIXED (incidental gap found and closed) | `rollingOptionArchive` had no explicit `NewTopic` `@Bean` in `KafkaTopicConfig` (relied on broker auto-create defaults, unlike every sibling historical-archive topic) — added `rollingOptionArchiveTopic()` and a new `rollingOptionArchiveDlqTopic()` bean/property (`rollingOptionArchiveDlq`, defaulted to `marketdata.historical.rolling-option-archive.dlq`), verified by new `KafkaTopicConfigTest` cases. |
| Iceberg schema/partitioning | IMPLEMENTED, CODE-LEVEL VERIFIED | `RollingOptionIcebergSchema` (25 columns; prices `decimal(18,4)`, IV `decimal(18,6)`, all market-data fields except identity/provenance nullable); `IcebergCatalogBootstrap.bootstrapRollingOptionTable(JdbcCatalog)` added additively (existing `bootstrapTable(JdbcCatalog)` signature/behavior unchanged — verified by the existing wide call-site surface still compiling and passing). Verified via `RollingOptionIcebergBootstrapTest` (H2 catalog + real Parquet write/readback, asserts nullable fields round-trip as genuinely `null`, not zero/defaulted). |
| Database/migration changes | DEFERRED BY APPROVED SCOPE (not required) | This batch introduces a new Iceberg table only, not a Postgres schema change — no Flyway migration was needed or added. |
| Downstream dataset-manifest / historical query-export integration for rolling-option data | DEFERRED BY APPROVED SCOPE | Not requested by Batch 8's approved scope beyond closing the archival-consumer gap itself; tracked as the residual follow-up item in the updated KI-50 entry. |
| Full flink-datalake regression | RUNTIME VERIFIED | 92 tests, 0 failures, 0 errors, `BUILD SUCCESS` (up from 75 — 17 new tests added this batch: `RollingOptionRecordValidatorTest`, `RollingOptionArchiveRecordDeserializationSchemaTest`, `RollingOptionIcebergBootstrapTest`). |
| Full main-module regression | RUNTIME VERIFIED | 861 tests, 0 failures, 0 errors, 1 pre-existing skip, `BUILD SUCCESS` (up from 859 — 2 new `KafkaTopicConfigTest` cases added this batch). |
| Flink MiniCluster integration test for `RollingOptionArchiveJob` | NOT PERFORMED | Unlike `DataLakeArchiveJobIntegrationTest` for candles, no equivalent MiniCluster-based integration test was written this batch for the new job — code-level and Iceberg-round-trip verification only. Document as a residual gap; add if/when required before production rollout. |
| Live Garage/Kafka/Postgres/Flink runtime verification | NOT PERFORMED | No Docker/Testcontainers runtime pass was performed this batch (consistent with the ongoing Testcontainers connectivity limitation reported in prior batches); only unit/H2/local-filesystem-backed verification was done. |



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
- `RollingOptionArchiveJob` (Batch 8) has not been exercised against a live Flink
  MiniCluster, Kafka, or Postgres/Iceberg-JDBC-catalog stack — only unit- and
  H2/local-filesystem-Iceberg-tested. No Docker/Testcontainers runtime pass was
  performed for this job this session.

## Part 3 (Prompt 4 of 5) — residual correctness and architecture reconciliation

This pass was a **bounded reconciliation and gap-closure review**, not a rewrite: inspect
mandatory residual-correctness items first, then spot-check the broader high-throughput/
reliability/observability/integration-readiness sections for genuine, concrete defects —
implementing only real fixes found, and documenting everything else precisely rather than
re-auditing subsystems already verified in Batches 1-8.

| Area | Status | Notes |
|---|---|---|
| 4.1 Rolling-option deployment wiring | CODE-LEVEL VERIFIED (no change needed) | Re-confirmed `flink-datalake-rolling-option-job-submit` docker-compose service, `ROLLING_OPTION_ARCHIVE_*` env vars, explicit main-class override, and `IcebergCatalogBootstrap.bootstrapRollingOptionTable` wiring from Batch 8 are all present and unchanged. |
| 4.2 Actual duplicate protection | CODE-LEVEL VERIFIED, documented precisely | Confirmed both `DataLakeArchiveJob` and `RollingOptionArchiveJob` are append-only Iceberg sinks (`.upsert(false).append()`); duplicate protection is bounded to Flink checkpoint-coordinated recovery, not a storage-level guarantee. Recorded as **KI-58** — an accepted, pre-existing risk boundary (not a new defect), consistent with the already-accepted candle-job design. |
| 4.3 Rolling-option historical access | CONFIRMED GAP, DEFERRED BY APPROVED SCOPE | `HistoricalDatasetQueryService`/`IcebergHistoricalQueryReader` remain candle-only; no revision/publication concept exists for rolling-option data. Building a parallel query/export path is a substantial new capability, explicitly out of this pass's bounded scope per the mandate's "do not rebuild the existing historical query/export architecture" instruction. Recorded as **KI-59**. |
| 4.4 Archive reliability | CODE-LEVEL VERIFIED (no change needed) | Re-confirmed via existing `GarageRemoteArchivePromoterTest`/`HypertableLifecycleSchedulerTest`: checksum-mismatch detection, idempotent retry (same S3 key), fail-safe retention gating (`findVerifiedManifest` only), and no destructive operation on a failed/partial promotion. |
| Kafka reliability (idempotent producer, partition keys) | CODE-LEVEL VERIFIED (no change needed) | `KafkaProducerConfig.tickProducerFactory`/`durableProducerFactory` both set `acks=all` + `enable.idempotence=true`; `RollingOptionOutboxDispatcher` keys its `ProducerRecord` by `rollingSeriesId` (not null), preserving per-series partition ordering, matching the pattern already used for other durable archive events. |
| High-throughput architecture / Rust-Java boundary / Flink recovery / storage lifecycle / Service 2-3 integration contracts / observability / security / technical debt (mandate sections 5-18) | RETAIN — no new defect found | These subsystems were already reviewed and documented across Batches 1-8 (see `KNOWN_ISSUES.md` KI-01 through KI-57 and this file's earlier sections); this pass's targeted spot-checks (above) found no additional concrete defect warranting a code change. Re-auditing every subsystem line-by-line in this single pass was judged out of proportion to the mandate's own "do not rebuild"/"no speculative work" constraints and was not performed. |
| Full main-module regression (Part 3) | RUNTIME VERIFIED | 862 tests, 0 failures, 0 errors, 1 pre-existing skip, `BUILD SUCCESS` (7m28s). Docker/Testcontainers connectivity succeeded this run (unlike the `ryuk`-connectivity failures reported in every prior batch) — all embedded-Postgres-backed integration tests (e.g. `CandleCorrectionOutboxPostgresTest`, `RollingOptionIngestionPostgresTest`, `DatasetProcessingFoundationPostgresTest`) ran and passed against a real database this time. |
| Full flink-datalake regression (Part 3) | RUNTIME VERIFIED | 92 tests, 0 failures, 0 errors, `BUILD SUCCESS` (no `flink-datalake` source changed this pass; re-run for confirmation only). |
| Live Docker/Testcontainers runtime verification (Part 3) | RUNTIME VERIFIED (partial) | Unlike every prior batch, Docker/Testcontainers connectivity worked this run and exercised real embedded-Postgres integration tests. A live Kafka+Flink-MiniCluster+Iceberg-JDBC-catalog+Garage end-to-end run (the remaining gap noted for `RollingOptionArchiveJob` since Batch 8) was still not attempted this pass — out of this pass's bounded scope. |

See [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
and [`../11-knowledge-base/KNOWN_LIMITATIONS.md`](../11-knowledge-base/KNOWN_LIMITATIONS.md)
for the full register.
