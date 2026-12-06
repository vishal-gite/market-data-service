# Phase 4 — Current State Analysis

**Scope:** Service 1 (Market Data Service) only. Baseline = Phase 3 completion (see `docs/service-1-audit/phase3/` and the Phase 3 SQL task tracker: 23 tasks, 468/468 main tests passed, 17/17 flink-datalake tests passed). This document does not repeat the Pre-Phase-3 audit; it verifies what changed since, and what Phase 4 workstreams must build on.

**Evidence labels used throughout this package:** `VERIFIED_IN_SOURCE` (confirmed by direct file:line inspection), `TEST_VERIFIED` (confirmed by an existing/executed test), `DOCUMENTED_NOT_VERIFIED` (stated in docs/config but not runtime-confirmed, e.g. anything requiring a live Docker/Timescale/Kafka/Flink/Garage stack not available in this sandbox), `NOT_YET_OPERATIONAL` (code exists but no evidence it runs in any deployed environment), `GAP_IDENTIFIED` (capability genuinely missing), `UNVERIFIED` (could not be confirmed from repo or reachable official docs), `ESTIMATE` (a number explicitly computed/assumed, never claimed as measured).

---

## 1. Historical Ingestion Engine (Workstream 1 foundation) — MATURE, DO NOT REBUILD

- `BackfillTaskCoordinator.submitJob()` partitions a date range via `HistoricalDateChunker.partitionIntoChunks()` into day-sized chunks, persists a `SUBMITTED` job row, and schedules `BackfillWorker` execution per chunk (`BackfillTaskCoordinator.java:64-106`). **VERIFIED_IN_SOURCE**
- Job lifecycle states: `SUBMITTED, IN_PROGRESS, COMPLETED, PARTIALLY_FAILED, FAILED, CANCELLED` (`BackfillJobState.java:3-10`). **VERIFIED_IN_SOURCE**
- Checkpointing: completed chunks are recorded by `(job_id, chunk_start_time, chunk_end_time)` upsert; resumed jobs skip chunks already present via `findSuccessfulChunks()` (`JdbcHistoricalBackfillRepository`). **VERIFIED_IN_SOURCE**
- Retry: per-chunk retry up to a configured attempt count with exponential backoff capped at 30s (`BackfillWorker.java:112-143,240-249`). **VERIFIED_IN_SOURCE**
- Candle persistence: upsert on `(bucket, instrument_token, timeframe)`; live-ingested rows are protected from historical overwrite. There is no idempotency key at `submitJob()` — resubmitting the same range creates a new job UUID (duplicate-submission is an operator responsibility, not a system guarantee). **VERIFIED_IN_SOURCE / GAP_IDENTIFIED (minor)**
- Provider rate limiting: Dhan uses a Bucket4j limiter + concurrency semaphore (`DhanRequestRateLimiter.java`); Kite has its own limiter (`KiteHistoricalClientImpl.java:73`). **VERIFIED_IN_SOURCE**
- Schema: V6 migration creates `historical_backfill_jobs` and `historical_chunk_executions`. **VERIFIED_IN_SOURCE**
- **No TODO/FIXME/UnsupportedOperationException found under `com.marketdata.historical`.** **VERIFIED_IN_SOURCE**

**Phase 4 implication:** This engine is reused as-is for any Phase 4 expansion (additional timeframes, instrument universes, coverage reconciliation). Per master-prompt rule, it must not be rebuilt.

---

## 2. Canonical Instrument Identity (Workstream 2 foundation)

- `canonical_instruments` (deterministic UUID PK) + `provider_instrument_mappings` (provider, provider token, canonical ID, `mapping_version`, `effective_from`, `effective_to`, status, validation status) — introduced in V11, append/versioned rather than overwritten. Closing a mapping sets `effective_to` + `SUPERSEDED` and inserts a new version row (`CanonicalInstrumentMappingServiceImpl.java:99-158`). **VERIFIED_IN_SOURCE**
- `resolveCanonicalId(provider, token, asOf)` performs correct point-in-time resolution: `effective_from <= asOf < effective_to`, never fabricating identity for ambiguous/unmapped tokens (`CanonicalInstrumentMappingServiceImpl.java:161-185`). This closes pre-Phase-3 risk **R5**. **VERIFIED_IN_SOURCE, TEST_VERIFIED** (Phase 3 regression)
- `market_ticks.canonical_instrument_id` (V12) is nullable, added with **no backfill** (old ticks intentionally remain null). `market_candles_1m.canonical_instrument_id` (V13) is nullable **with a one-time backfill** that joins each candle's bucket timestamp against mapping validity windows; ambiguous/unmapped rows are left null rather than fabricated. This closes **R6**. **VERIFIED_IN_SOURCE**
- Provider token representation differs materially by provider:
  - Kite: string `instrumentToken`.
  - Dhan: composite `(ExchangeSegment code << 32) | SecurityId`.
  - Angel One: composite `(exchangeType << 32) | token`.
  Identity key = `(provider, provider_instrument_id)` — provider IDs are **not interchangeable** across providers or reusable as a global key. **VERIFIED_IN_SOURCE**
- "Legacy instrument_master" is actually a set of versioned tables: `instrument_master_versions`, `exchange_instruments`, `derivative_contracts` (V1, V3). **VERIFIED_IN_SOURCE**
- Sync cadence: Kite 08:00 IST, Dhan 08:05 IST, Angel One 08:10 IST (when enabled), via `InstrumentMasterScheduler` / `ProviderInstrumentMappingSyncScheduler`. The Dhan/Angel daily re-sync was added in Phase 3 (`task2.1-archival`, see §4 below) — previously Dhan/Angel synced once only, at application startup. **VERIFIED_IN_SOURCE**
- Expired mappings are retained/superseded on remap, never deleted. **A mapping's absence from a later provider master does not automatically close the row** — closure only happens when a new mapping is explicitly registered for the same provider token. **VERIFIED_IN_SOURCE**
- **Lot size (R15 — still open):** `canonical_instruments` holds a single current-value lot-size field. No dedicated effective-dated lot-size-history table exists. Phase 3's R21 fix addressed a narrower "freeze bug," not the full lot-size-history redesign recommended pre-Phase-3. **GAP_IDENTIFIED — still open, carried into Phase 4 Risk Register.**

---

## 3. Instrument Master "Archival" — Reconciling the Phase 3 Claim

The Phase 3 tracker records `task2.1-archival` (Capability B/C) as `IMPLEMENTED_AND_TESTED`. Direct re-verification this session (grep for `InstrumentMasterArchival|MasterSnapshot|ArchivalScheduler`: no matches; SQL tracker note re-read) clarifies the **actual** scope delivered, which is narrower than "instrument master archival" as a name suggests:

- **What Phase 3 actually built:** `ProviderInstrumentMappingSyncScheduler` — a new daily cron (Dhan 08:05 IST, Angel 08:10 IST, staggered after Kite) that re-runs the existing sync methods, closing the specific gap that Dhan/Angel previously synced only once at application startup. No new schema was introduced; the append-only `provider_instrument_mappings` table (V11) is what Phase 3 is calling "the archival layer."
- **What this does NOT provide:** a dedicated point-in-time **full provider instrument-master snapshot** (i.e., archiving the complete daily master file/response from each provider, independent of whether any token in it was ever requested/mapped by the running system). Today, a provider token only enters the historical record if the sync process explicitly registers a mapping for it. A contract that existed in a provider's master file but was never referenced by the system (e.g., an illiquid/unused expired option) leaves no trace.
- **Conclusion:** Phase 3 closed the *recurring sync* gap (contracts appearing after startup and expiring before restart are now captured daily). It did **not** build a full historical/forensic instrument-master archive capable of reconstructing the entire provider universe at an arbitrary past date. This is a genuine, still-open gap and is carried forward into Phase 4 Workstream 2. **GAP_IDENTIFIED (reconciled)**

---

## 4. Historical Coverage Ledger (Workstream 3 foundation)

- V14 creates `historical_coverage_ledger`: `instrument_token, trading_symbol, timeframe, trading_date, is_derivative, candle_count, expected_candle_count, status (COMPLETE/PARTIAL/MISSING), first_candle, last_candle, checked_at`, PK `(instrument_token, timeframe, trading_date)`. **VERIFIED_IN_SOURCE**
- **Gap:** The ledger is **not wired to backfill job completion**. A separate weekday scheduler, `HistoricalCoverageGapDetectionScheduler` / `HistoricalCoverageGapDetectionService`, reconciles a rolling lookback window independently, and only for the 1-minute timeframe. A job finishing does not synchronously update ledger state. **GAP_IDENTIFIED**
- **Phase 4 implication:** Workstream 3 should evaluate whether to (a) extend the existing ledger to be timeframe-general and job-completion-triggered, or (b) keep it as a reconciliation-only safety net and layer a job-linked "coverage event" on top. Per master-prompt rule, avoid creating a duplicate tracking system — extend, don't replace.

---

## 5. Dataset Manifest & Downstream Contract (Workstream 6 foundation)

- `DatasetManifest` (19 fields, MVP) vs. the full target in `docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md`. Full field-by-field diff in `PHASE_4_DATA_MODEL.md` §2. Key present fields: `datasetId`, `datasetVersion` (fixed at `1`), `jobId`, `provider`, nullable `canonicalInstrumentId`, `fromTimestamp`/`toTimestamp`, `timeframe`, `recordCount`, `completenessStatus` (`COMPLETE/PARTIAL/FAILED`). **VERIFIED_IN_SOURCE**
- Missing vs. target: `sourceLineage` (provider request IDs), `assetClass`, `tradingSessionsCovered`, `datasetCategory`, `storageLocation`, `icebergSnapshotId`, `schemaVersion`, `instrumentMasterVersion`, `qualitySummary`, full `missingDataSummary`, `commitTimestamp`, `retryLineage`, multi-instrument `instruments[]` shape. **GAP_IDENTIFIED**
- **Publishing is manual**, not automatic: `POST /api/v1/historical/jobs/{jobId}/manifest/publish` (`HistoricalController.java:130-134`). `BackfillWorker`'s completion path has no manifest-publish call (`BackfillWorker.java:174-189`). `KafkaDatasetManifestEventPublisher` documents itself as on-demand only. **VERIFIED_IN_SOURCE**
- Manifest version is **literally fixed at `1`** (`DatasetManifestService.java:54-57`) — no increment on republish/reprocessing. **VERIFIED_IN_SOURCE**
- A real Kafka producer exists (not just a configured topic): `KafkaDatasetManifestEventPublisher` sends a `DatasetManifestEvent` envelope (containing the `DatasetManifest`) keyed by `datasetId` to topic `marketdata.historical.dataset-manifest`. **VERIFIED_IN_SOURCE**
- Events: `JOB_COMPLETED` + `DATASET_READY` for COMPLETE, `JOB_COMPLETED` for PARTIAL, `JOB_FAILED` for FAILED (`DatasetManifestEventFactory.java:24-33`). **VERIFIED_IN_SOURCE**
- **Canonical ID in downstream event payloads:** normalized tick/candle events are `MarketEventEnvelope<NormalizedTick>` / `MarketEventEnvelope<CandleBar>`; canonical ID lives in envelope `EventMetadata`, not the tick/candle body, and is populated via `.orElse(null)` — **not guaranteed non-null** in normal flow (`MarketDataPublishingServiceImpl.java:71-109`, `EventMetadata.java:34-38`). **GAP_IDENTIFIED**
- **No dataset lineage join from a candle row back to the job/manifest that produced it**: `market_candles_1m` (V13) has no `job_id`/`source_job_id` column; job/chunk IDs live only in the separate `historical_backfill_jobs`/`historical_chunk_executions` tables. A downstream consumer cannot ask "which dataset/job produced candle X" directly from the candle table. **GAP_IDENTIFIED**

**Phase 4 implication:** Workstream 6 ("dataset manifest and reproducibility") is NOT starting from zero — the manifest MVP, Kafka publishing, and completeness-status logic from Phase 3 are reusable infrastructure. The real gaps are: (1) automatic publish-on-completion, (2) schema breadth (lineage/storage-location/quality fields), (3) per-row lineage back-reference, (4) guaranteed non-null canonical ID on normalized events.

---

## 6. Storage, Kafka, Flink, Iceberg Layer (Workstreams 5 & 7 foundation)

### TimescaleDB
- `market_ticks` (hypertable on `time`, PK `(time, instrument_token, tick_id)`); `market_candles_1m` (hypertable on `bucket`, PK `(bucket, instrument_token, timeframe)`). **VERIFIED_IN_SOURCE** (`V1__initial_schema.sql:39-42,87-90`)
- Compression enabled (segment-by `instrument_token`, order-by time/bucket DESC) in V2. **VERIFIED_IN_SOURCE**
- V15 (Phase 3) adds `add_compression_policy` for ticks after 7 days and candles after 30 days. **This has not been verified against a live Timescale instance** (Docker unavailable in this sandbox) — treat as configured, not confirmed-operational. **DOCUMENTED_NOT_VERIFIED**
- V12 adds 90-day retention policy for `market_ticks`. No candle retention policy exists. **VERIFIED_IN_SOURCE**
- Indexes support `(instrument_token, bucket DESC)` and partial `(canonical_instrument_id, bucket DESC)` candle queries. **VERIFIED_IN_SOURCE**

### Kafka
- Topics: `normalizedTicks` (16 partitions/48h/snappy), `candles1m/5m/15m` (8 partitions/30d/snappy each), `candlesCorrected` (4/30d/snappy), `qualityDlq` (3/14d), `systemEvents` (3/7d), `historicalArchive` (8/14d/snappy), `historicalArchiveDlq` (3/30d), `datasetManifest` (default `marketdata.historical.dataset-manifest`, **no topic bean/broker config found** in `KafkaTopicConfig` — partition/retention/compression not established for this topic). **VERIFIED_IN_SOURCE / GAP_IDENTIFIED (manifest topic config)**
- Serialization is Jackson JSON throughout (producers and the Flink archive consumer). **No Avro, no external Schema Registry.** Schema evolution is tracked only via an internal `schemaVersion` field in `EventMetadata` plus `MarketEventSchemaRegistry` compatibility checks. **VERIFIED_IN_SOURCE**
- Partition key: `canonicalInstrumentId` when available; falls back to `kite:<instrumentToken>` with a metric/warning when not — i.e., provider-token partitioning is a best-effort fallback, not the designed target. **VERIFIED_IN_SOURCE**

### Flink / Iceberg (`flink-datalake` module)
- `DataLakeArchiveJob`: consumes `historicalArchive` topic, validates/routes, sinks to Iceberg; malformed records go to a Kafka DLQ. **VERIFIED_IN_SOURCE**
- `IcebergCatalogBootstrap`: JDBC catalog, bootstraps table `historical.candles`, partition spec `day(bucket_start_time)`. **VERIFIED_IN_SOURCE**
- `HistoricalCandleIcebergSchema`: 20 fields (record/canonical ID/provider/token/exchange/segment/symbol/interval, zoned bucket start/end, decimal(18,4) OHLC, long volume, optional long OI, source job/chunk IDs, zoned ingestion timestamp, integer schema version). **VERIFIED_IN_SOURCE**
- `IcebergCompactionJob` (Phase 3 addition): `RewriteDataFiles`, 512 MiB target, ≥5 input files, 60-minute rate limit. **This is a standalone job, not wired into `DataLakeArchiveJob`, and there is no evidence of a production cron/scheduler invoking it** — the Compose submitter invokes the archive job JAR only. **VERIFIED_IN_SOURCE / NOT_YET_OPERATIONAL**
- `docker-compose.yml` defines Garage (S3-compatible object storage), a Flink cluster, and a one-shot archive-job submitter — this is deployment **configuration**, not evidence the pipeline runs in any live environment today. **DOCUMENTED_NOT_VERIFIED**
- `DataLakeArchiveJob` checkpoints every 60s, committing a new Iceberg snapshot per checkpoint — this creates small-file pressure that only `IcebergCompactionJob` addresses, and that job's operational status is unconfirmed (see above). **VERIFIED_IN_SOURCE**

### Bronze/Silver evaluation (Workstream 5)
- Validation happens **in memory** before anything is persisted or published (`MarketDataNormalizationServiceImpl.java:112-127`) — rejected/quarantined ticks never reach Kafka or TimescaleDB. **There is no raw/unvalidated-payload persistence layer anywhere** (no `RawTickEvent`, no raw Kafka topic, no raw table). The Flink DLQ's `rawPayload` is the malformed **archive Kafka record**, not the original unvalidated provider WebSocket payload. **VERIFIED_IN_SOURCE / GAP_IDENTIFIED**
- **Conclusion:** TimescaleDB(live) + Iceberg(candle archive) is a two-tier split by *retention horizon*, not a Bronze/Silver/Gold split by *validation stage*. There is no durable Bronze (raw) layer today. Introducing one would add replay/audit/re-normalization capability (e.g., re-deriving candles if a normalization bug is fixed later) but is a genuinely new capability, not a renaming of something that exists. See `PHASE_4_TARGET_ARCHITECTURE.md` §4 for the recommendation (evaluate-only per master-prompt rule 1/deferred list).

---

## 7. Summary — What Exists vs. What Is Still Needed

| Area | Status |
|---|---|
| Historical backfill engine (chunking, checkpointing, retry, rate-limiting) | **Mature — reuse as-is** |
| Canonical instrument identity + point-in-time resolution (R5) | **Implemented and correct — reuse** |
| Candle canonical backfill (R6) | **Implemented with real backfill logic — reuse** |
| Lot-size effective-dated history (R15) | **Still open — Phase 4/5 candidate** |
| Full instrument-master point-in-time snapshot archival | **Still open — narrower daily-resync fix only exists** |
| Coverage ledger | **Exists, but decoupled from job completion and 1m-only — extend, don't replace** |
| Dataset manifest (MVP) | **Exists; schema is a subset of target contract; publish is manual, not automatic** |
| Candle→job/manifest lineage | **Does not exist** |
| TimescaleDB compression/retention policies | **Configured (V15), not yet operationally verified** |
| Iceberg compaction job | **Code exists, not confirmed scheduled/running anywhere** |
| Bronze/raw-payload persistence | **Does not exist** |
| Live depth/order-book capture | **Does not exist; `OrderBookDepth` model (5-level) exists but unused for archival** |
| Historical depth/tick/order-book backfill from providers | **Not available from any of the three providers (see Provider Capability Matrix)** |
