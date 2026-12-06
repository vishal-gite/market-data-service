# Phase 5 — Current State Analysis

Service 1 (Market Data Service). Analysis-only document. All claims below are grounded in code/config found in this repository at the time of writing; anything not found is explicitly marked **NOT FOUND**, and anything inferred (not directly stated by code) is marked **INFERRED**. This document does not propose changes — see `PHASE_5_TARGET_ARCHITECTURE.md` for that.

## 1. Historical backfill engine (reuse target for Phase 5)

- **Job model:** `BackfillTaskCoordinator.submitJob` partitions a requested date range via `HistoricalDateChunker`, creates a UUID-identified job (`BackfillJobProgress`) in `SUBMITTED` state, persisted through `HistoricalBackfillRepository`. Job states: `SUBMITTED`, `IN_PROGRESS`, `COMPLETED`, `PARTIALLY_FAILED`, `FAILED`, `CANCELLED`.
- **Execution:** `BackfillWorker.run` marks the job `IN_PROGRESS`, reads `findSuccessfulChunks(jobId)` to skip already-completed windows (checkpoint/resume mechanism — resume is derived from persisted chunk-success records, not an in-memory cursor), fetches candles per chunk, validates instrument/interval/window/ordering, strips future-bucketed candles, batch-upserts, then publishes archive events and reconciles coverage.
- **Retry:** retries `RateLimitExhaustedException`, `TransientDataAccessException`, retryable `HistoricalClientException`; exponential backoff from 500ms capped at 30s, up to configured `retryAttempts`. Non-retryable chunk failures are audited and the job becomes `PARTIALLY_FAILED`; processing continues to remaining chunks.
- **Cancel:** cooperative cancellation flag checked between chunks; `BackfillTaskCoordinator.shutdown()` is `@PreDestroy`-driven.
- **Concurrency:** `Executors.newFixedThreadPool(maxConcurrentRequests)` + `Semaphore(maxConcurrentRequests + batchSize)` for submission backpressure. Explicit bounded queue configuration: **NOT FOUND**.
- **Rate limiting:** the worker retries on `RateLimitExhaustedException`, but a direct call site to a `HistoricalRateLimiter`-type component from the worker/coordinator: **NOT FOUND** in the inspected files (may exist in provider client classes, out of this analysis's direct scope).
- **Multi-instrument discovery:** `MultiInstrumentBackfillEngine.submit` validates feature/entitlement/selection, resolves configured option underlyings, deduplicates by token, submits one job per selection.
- **REST surface** (`HistoricalController`, base `/api/v1/historical`): `POST /backfill/discover`, `POST /backfill`, `GET /jobs/{jobId}`, `POST /jobs/{jobId}/resume`, `POST /jobs/{jobId}/cancel`, `GET /jobs/{jobId}/reconciliation`, `GET /jobs/{jobId}/failures`, `GET /jobs/{jobId}/manifest`, `POST /jobs/{jobId}/manifest/publish`, `GET /coverage/{instrumentToken}`, `GET /candles/{instrumentToken}`.

**Phase 5 implication:** this engine is the *only* ingestion mechanism and must not be duplicated. Phase 5 processing (dataset construction, multi-timeframe prep) is strictly downstream of data this engine (or live ingestion) has already persisted and reconciled — it is a *new consumer* of existing state, not a new ingestion path.

## 2. Canonical instrument identity

- `CanonicalInstrument`: canonical UUID (deterministic from defining attributes, not provider tokens), instrument class, underlying, expiry, strike, option type, exchange, segment, lot/tick size, trading symbol, status, contract-valid-from/to, timestamps.
- `ProviderInstrumentMapping`: provider, provider instrument ID, canonical UUID, exchange/segment, mapping version, effective-from/to, source/status, validation status/violations. `isResolvableAt(asOf)` requires active status + valid validation + non-null canonical ID + `effectiveFrom <= asOf < effectiveTo`.
- Candle persistence (V13 `candle_canonical_identity`) adds a nullable `canonical_instrument_id` to `market_candles_1m`, resolved only for unambiguous, valid, effective-time mappings; backfill of historical rows leaves unresolved rows `NULL` rather than guessing.
- Historical archive events (`HistoricalArchiveEventPublisher`) resolve canonical identity **effective at the candle's `bucketStartTime`** (point-in-time, not "now") — if no mapping/canonical row resolves, the event is skipped (logged), not spooled with a guessed identity.
- `DatasetManifestService.buildManifest` resolves provider/canonical ID as of `Instant.now()` (current identity, not point-in-time at ingestion) — a documented and intentional difference in resolution time between the archive path (historical/point-in-time) and the manifest path (current/administrative).

**Phase 5 implication:** any dataset-construction job must replicate the archive publisher's point-in-time resolution discipline (resolve identity as-of the candle's own timestamp), not the manifest's "as of now" shortcut, or it will silently misattribute instruments whose provider mapping changed over time.

## 3. Historical storage — division of responsibility actually found

| Layer | Role found in code | Status |
|---|---|---|
| TimescaleDB/Postgres (`market_candles_1m`, canonical/coverage/snapshot/manifest tables) | System of record for persisted candles, canonical identity, coverage ledger, dataset manifests/publication outbox, instrument snapshots | **IMPLEMENTED** |
| Kafka (`marketdata.historical.archive`, `.dlq`, `.dataset-manifest`) | Transport from Postgres-backed ingestion to the Flink data-lake pipeline, and manifest event distribution | **IMPLEMENTED** |
| Flink (`DataLakeArchiveJob`) | Streaming consumer of the archive topic; routes valid/invalid records; writes valid rows into an Iceberg table via `FlinkSink` | **IMPLEMENTED**, unbounded streaming job, exactly-once checkpointing (60s interval) |
| Parquet | Produced *through* the Iceberg sink (no direct raw-Parquet writer found) | **IMPLEMENTED** (as an Iceberg storage format, not a standalone path) |
| Iceberg (`historical.candles` table, JDBC catalog backed by Postgres) | Durable columnar archive, partitioned by `day(bucket_start_time)`, 20-column schema | **IMPLEMENTED** for writes; compaction exists (`IcebergCompactionJob`) but its scheduling/execution is **UNVERIFIED** (Docker unavailable); snapshot expiry (`expireSnapshots`): **NOT FOUND** |
| Garage (S3-compatible) | Backing object store for the Iceberg warehouse, wired via `DATALAKE_S3_*` env vars in Compose | **IMPLEMENTED/configured**, but bucket provisioning/credential validity is **UNVERIFIED** (Docker unavailable) |

**Read path:** no production code path was found that reads back from Iceberg/Parquet for querying or dataset retrieval. The pipeline as it exists today is **write-only in production**; only tests read the Iceberg table back for assertions. This is the single largest concrete gap Phase 5 must close (see `PHASE_5_GAP_ANALYSIS.md`).

## 4. Phase 4 foundations (coverage + manifest) — what Phase 5 inherits

- **Coverage ledger** (`historical_coverage_ledger`, V14/V17): keyed `(instrument_token, timeframe, trading_date)`; status `COMPLETE`/`PARTIAL`/`MISSING` computed against expected session-second counts (90% completeness threshold); `source` distinguishes `SCHEDULED` reconciliation vs `JOB_COMPLETION` (synchronous, written by `BackfillWorker` on every terminal job state). This is the authoritative coverage signal Phase 5 dataset construction must consult — not a reimplementation.
- **Dataset manifest** (`DatasetManifest`, schemaVersion 2): fields `datasetId, datasetVersion, schemaVersion, jobId, instrumentToken, tradingSymbol, isDerivative, exchangeSegment, provider, canonicalInstrumentId, timeframe, fromTimestamp, toTimestamp, chunksSucceeded, chunksFailed, chunksPending, recordCount, completenessStatus, missingDataEvaluationStatus, missingDataSummary, jobCreatedAt, generatedAt`. `missingDataEvaluationStatus` (`EVALUATED`/`UNAVAILABLE`) distinguishes "coverage checked, list may be empty" from "coverage lookup failed/unavailable" (Phase 4.3 fix).
- **Reliable publication** (`dataset_manifest_publications` outbox, V18): keyed `(job_id, dataset_version, completeness_status)`; `PENDING`/`PUBLISHED`/`FAILED`; recovery scheduler retries stuck rows; deterministic Kafka `eventId` for consumer dedup. Delivery is at-least-once, not exactly-once.
- **`DatasetManifest` is per-job, per-instrument, per-timeframe** — it describes one backfill job's outcome, not a multi-instrument, multi-timeframe research dataset. Phase 5's "research dataset" concept (Batch 5.4) is a materially larger unit than today's manifest and will need its own model that *references* (not replaces) per-job manifests as provenance inputs.

## 5. Multi-timeframe candle infrastructure

- `TimeFrame` enum supports 8 values: `1m, 3m, 5m, 10m, 15m, 30m, 1h, 1d`.
- **Only 1m→5m and 1m→15m roll-up is actually implemented** (`MultiTimeFrameAggregator`, live/streaming path, listens for closed 1-minute bars). **3m, 10m, 30m, 1h, 1d: NOT FOUND** as either direct tick aggregation or roll-up from 1m in the inspected aggregator classes, despite being valid enum values and valid `TimeFrame` query parameters on the historical candle/coverage endpoints.
- Candle corrections (`CandleCorrectionEngine`) update high/low (and conditionally OI) on late ticks against an already-persisted candle; the correction record stores old/new **close** + reason, not a full snapshot or version counter. Downstream notification is via `KafkaCandleCorrectionEventPublisher` → `marketdata.candles.corrected`. **No reprocessing hook from a correction into historical archive/dataset state was found** — a correction updates the live OLTP candle and emits a correction event, but does not appear to re-trigger re-archival into Iceberg or re-evaluation of a dataset manifest.
- Trading calendar: `NseHolidayProvider` (fixed + manually curated variable holidays through 2025, degrading to fixed-only beyond that), `DerivativeExpiryResolver` (Thursday pre-June-25-2025, Tuesday after, for NSE F&O), `MarketSessionResolver`/`MarketTimingConfig` (session windows in `Asia/Kolkata`). **Explicit early-closure modeling: NOT FOUND.**

**Phase 5 implication:** "multi-timeframe historical dataset preparation" (Batch 5.5) cannot simply assume 3m/10m/30m/1h/1d candles already exist anywhere in the historical/archival path — they do not, outside of 1m. This is a central, previously-undocumented gap.

## 6. Kafka topic inventory

| Topic | Purpose | Partitions/RF | Retention |
|---|---|---:|---|
| `marketdata.ticks.normalized` | Normalized live ticks | 16/1 | 48h |
| `marketdata.candles.1m/.5m/.15m` | Candle events per timeframe | 8/1 each | 30d |
| `marketdata.candles.corrected` | Candle corrections | 4/1 | 30d |
| `marketdata.quality.dlq` | Quality quarantine DLQ | 3/1 | 14d |
| `marketdata.system.events` | System/market-state events | 3/1 | 7d |
| `marketdata.historical.archive` | Historical candles -> Flink | 8/1 | 14d |
| `marketdata.historical.archive.dlq` | Flink DLQ | 3/1 | 30d |
| `marketdata.historical.dataset-manifest` | Manifest events | config-driven, not found as an explicit `KafkaTopicConfig` entry | not found |

No `@KafkaListener` consumer exists in the main Spring Boot application for the archive/manifest topics — the Flink job is the only archive consumer, and manifest-event consumers (S2/S3) are external to this repository.

## 7. Infrastructure (Docker Compose) — operational vs. planned

Single `docker-compose.yml` defines: `app` (Spring Boot), `postgres` (`timescale/timescaledb-ha:pg16`), `redis`, `kafka` (single-node, 3 partitions default, RF=1), `garage` (S3-compatible), `flink-checkpoint-dir-init`, `flink-jobmanager`, `flink-taskmanager`, `flink-datalake-job-submit` (one-shot `flink run -d` of a pre-built jar). No separate Iceberg catalog service — the catalog is JDBC-backed via the same Postgres instance. No compaction-job service/scheduler is defined in Compose; `IcebergCompactionJob` documents itself as externally scheduled (cron/manual) but Compose does not wire that scheduling.

Redis is used by application code (`RedisQuoteCacheWriter` for latest-quote cache, `NumericTraceIdAllocator` for trace-ID counters) — not merely declared in Compose and unused.

**Build structure:** root `pom.xml` is a single-module Spring Boot build; `flink-datalake` is a *separate*, independently-built Maven project (own `pom.xml`, produces `flink-datalake-job.jar`) with **no shared module/classpath** with the main app — the two communicate exclusively through Kafka topics and shared database schema (Iceberg JDBC catalog tables + the `historical.archive` topic contract), never through shared Java classes.

## 8. Existing documentation inventory (not duplicated here)

Root `docs/` contains ~40 files spanning Phase 1-4 Service 1 work plus historical-specific analysis docs (`HISTORICAL_*`), each already covering backfill feasibility, provider capability, data-model design, S2/S3 dataset contract, performance/scale modeling, etc. `docs/service-1-phase4/` contains the 10 Phase 4 documents (current-state, decisions, target architecture, data model, roadmap, risk register, provider matrix, tracker, report, runtime-validation-pending). This Phase 5 analysis treats those as prior art to extend, not duplicate — see `PHASE_5_DEPENDENCY_MATRIX.md` for explicit cross-references, and `docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md` in particular as the existing starting point for Batch 5.6's API design.

## 9. Summary classification

| Capability | Status |
|---|---|
| Historical backfill engine (jobs/chunks/checkpoint/retry/resume/cancel) | **IMPLEMENTED** |
| Canonical identity + effective-dated provider mapping | **IMPLEMENTED** |
| Coverage ledger (job-completion wired, timeframe-generalized) | **IMPLEMENTED** |
| Dataset manifest (per-job) + reliable publication outbox | **IMPLEMENTED** |
| Kafka archive transport to Flink | **IMPLEMENTED** |
| Flink streaming ingestion into Iceberg (JDBC catalog, Garage-backed) | **IMPLEMENTED**, checkpointed, exactly-once |
| Iceberg compaction | **PARTIALLY IMPLEMENTED** (job code + wiring tests exist; real-table rewrite behavior and production scheduling **UNVERIFIED**) |
| Iceberg snapshot expiry/retention | **NOT IMPLEMENTED** |
| Multi-timeframe candle generation (3m/10m/30m/1h/1d) | **NOT IMPLEMENTED** (only 1m, 5m, 15m exist) |
| Correction -> re-archival/reprocessing feedback loop | **NOT IMPLEMENTED** |
| Research dataset model (multi-instrument/contract, versioned, lineage-tracked) | **NOT IMPLEMENTED** |
| Dataset/Iceberg read/query API for S2/S3 | **NOT IMPLEMENTED** |
| Dataset lineage beyond per-job manifest fields | **PARTIALLY IMPLEMENTED** (manifest has job/provider/coverage fields; no processing-job identity, no input/output dataset graph) |
| Processing observability (Flink lag, checkpoint status, compaction status dashboards) | **NOT IMPLEMENTED** (metrics plumbing exists elsewhere in the platform; Flink/Iceberg-specific operational dashboards were not found) |
