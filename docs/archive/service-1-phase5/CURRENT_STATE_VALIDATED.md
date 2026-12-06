# Phase 5 — Current State, Re-Verified Against Source

Status: **CORRECTION PASS**. This document supersedes claims in `PHASE_5_CURRENT_STATE_ANALYSIS.md` wherever they conflict. It does not replace that document; both are retained. Every statement below was verified directly against code/migrations in this repository on this pass. Where the original document was wrong or imprecise, the correction is called out explicitly under **"Correction vs. prior doc."**

Legend: **IMPLEMENTED** / **PARTIALLY IMPLEMENTED** / **NOT IMPLEMENTED** / **NOT CONFIGURED** / **UNVERIFIED** (design exists, no runtime evidence).

---

## 1. Multi-timeframe candle aggregation

**IMPLEMENTED for 1m (input) → 5m, 15m only.**

- `MultiTimeFrameAggregator.onClosedOneMinuteBar` (`src/main/java/com/marketdata/candle/aggregator/MultiTimeFrameAggregator.java:39-47`) rolls up only into **5m and 15m**. `TimeFrame` enum (`src/main/java/com/marketdata/candle/model/TimeFrame.java:5-12`) declares **1m,3m,5m,10m,15m,30m,1h,1d** — six of those eight values (3m,10m,30m,1h,1d — plus 1m itself as a non-derived input) have **no roll-up logic anywhere**. Storage/query code can reference any `TimeFrame` value; this does **not** imply the data exists.
- `TimeFrameBucketResolver.resolveFloorBucket` (`...builder/TimeFrameBucketResolver.java:10-22`) is a pure epoch-floor function. **No NSE session-window or holiday-calendar integration in the aggregation path** — the calendar module (IST session times, holidays, special sessions) exists elsewhere but is not wired into the aggregator.
- Roll-up fires when all expected 1m slots have arrived **or** an incoming 1-minute bar's end exactly equals the higher bucket's end (`MultiTimeFrameAggregator.java:64-88`). Missing minutes do not block emission; the result is flagged partial/synthetic unless every expected slot is present and non-synthetic (`:103-114,128-144`).
- **No session-close flush exists.** If the market closes mid-bucket and no 1m bar's end coincides with the bucket boundary, the final partial bucket is **never emitted** — a genuine, previously under-stated gap.
- OHLC rule confirmed by code: first bar open, last bar close, max high, min low, **volume summed**, **OI = last bar's OI (not summed)**, tick counts summed (`:116-126`).
- Special sessions (Muhurat) are modeled in `NseHolidayProvider.fetchSpecialSessions` (`...calendar/provider/NseHolidayProvider.java:107-119`) but **not connected to the aggregator at all**, and the provider derives a fixed Nov-1 date rather than the actual (lunar-calendar-dependent) Muhurat date each year — i.e. even the calendar-side data is an approximation, not an authoritative source.
- **Early/reduced-closure session modeling: NOT FOUND anywhere** (calendar or aggregator).

**Correction vs. prior doc:** the prior gap analysis (G2) correctly identified that only 1m/5m/15m exist, but did not identify (a) the missing session-close flush for partial final buckets, or (b) that special-session data, even where it exists, is disconconnected from aggregation and date-approximate. Both are added as new findings here.

---

## 2. Candle correction → archive/Iceberg reconciliation

**NOT IMPLEMENTED.**

- `CandleCorrectionEngine.handleLateArrivingTick` (`...candle/correction/CandleCorrectionEngine.java:39-107`) adjusts high/low on late ticks, leaves close unchanged, updates OI only if positive, increments tick count, persists a correction audit row, and upserts the corrected candle via `JdbcCandleRepository` with conflict key `(bucket, instrument_token, timeframe)` (`JdbcCandleRepository.java:78-131`).
- The correction audit table (`candle_corrections`, added in `V2__market_candles.sql:26-38`) stores **old/new close only**, not a full before/after snapshot; the richer `CandleCorrectionRecord` Java object (with full old/new candles) exists in-memory but is not fully persisted.
- A `CANDLE_CORRECTED` event is published via `CandleCorrectionPublishingListener` → `KafkaCandleCorrectionEventPublisher` to topic `marketdata.candles.corrected` (default, `KafkaTopicProperties.java:30`), schema version `1.0.0` (`MarketEventSchemaRegistry.java:25`).
- **No consumer of `marketdata.candles.corrected` touches Iceberg, Flink, or archival state.** The Flink `flink-datalake` module has no code referencing corrections, staleness, or reprocessing. A corrected candle is **never re-archived**, and any existing Iceberg row for that bucket is **never marked stale** — confirmed absent, not merely unimplemented-by-assumption.
- **No per-candle revision/sequence number or watermark exists.** The correction audit row's `id` is a UUID identity, not a monotonic version. The Iceberg `schema_version` field (`HistoricalCandleIcebergSchema.java:42-44`) is a **record-schema** version (i.e., "what shape is this Iceberg row"), unrelated to candle data revision.

**Correction vs. prior doc:** prior gap analysis (G5) stated "no feedback loop into the Iceberg archive" — confirmed true, but the prior doc assumed a correction sequence/version concept might exist informally; verification found **none at all**. This materially affects Batch 5.5/5.3 design (see `TIMEFRAME_AND_CORRECTION_SEMANTICS.md`).

---

## 3. Canonical identity resolution inconsistency — CONFIRMED

- `HistoricalArchiveEventPublisher.publishCandle` resolves canonical identity **as of the candle's own `bucketStartTime`** (`...historical/archive/HistoricalArchiveEventPublisher.java:65-70`).
- `DatasetManifestService.buildManifest` resolves canonical identity **as of `Instant.now()`** (`...historical/manifest/DatasetManifestService.java:108-120`).
- This is a real, confirmed inconsistency, not a hypothesis. It means the manifest's reported canonical instrument can differ from what is actually archived in Iceberg for the same dataset if a provider mapping changed between the data's trading date and manifest-generation time.

---

## 4. Iceberg table, partition and write-mode design

**IMPLEMENTED (append-only, single table, date-only partitioning).**

- Exactly one Iceberg table, `historical.candles`, defined in `HistoricalCandleIcebergSchema` (`flink-datalake/.../iceberg/HistoricalCandleIcebergSchema.java:20-44`) with record/canonical/provider identity, instrument metadata, interval + bucket timestamps, OHLCV/OI, source job/chunk, ingestion time, and a **record-schema** `schema_version` field.
- Partition spec: **day transform on `bucket_start_time` only** (`IcebergCatalogBootstrap.java:88-114`). **No partitioning by instrument, timeframe, or segment.** This is a scale risk for per-instrument/per-timeframe dataset queries (full-table scan + filter, not partition pruning) — more severe than the prior doc characterized it.
- Write path: `FlinkSink.forRow(...).upsert(false).append()` (`DataLakeArchiveJob.java:123-126`) — **strictly append-only**. No equality-delete or merge-on-read capability configured anywhere.
- `IcebergCompactionJob.buildMaintenancePipeline` (`IcebergCompactionJob.java:88-113`) registers **`RewriteDataFiles` only** — target file size, min input files, partial progress, commit-count/interval scheduling, rate limiting. **`expireSnapshots` and `rewriteManifests`: confirmed NOT FOUND**, not merely "partially implemented" as before — this is a hard gap with unbounded metadata/snapshot growth.

**Correction vs. prior doc:** prior doc said compaction was "partially implemented" (true) but did not flag that **partitioning by instrument/timeframe is entirely absent**, which is more architecturally significant for Phase 5 (a research-dataset query path needs instrument-level partition pruning, or query performance is already compromised before datasets layer anything on top).

---

## 5. Dataset manifest — NOT a persisted table

**Correction vs. prior doc (important):** earlier documents referred to "the dataset_manifest table" loosely. **There is no `dataset_manifest` database table.** `DatasetManifest` (`...historical/manifest/DatasetManifest.java`) is a **Java record assembled on demand** from `historical_backfill_jobs`, `historical_chunk_executions`, and `historical_coverage_ledger` — it is a computed view, not persisted state. Only the **publication outbox** (`dataset_manifest_publications`, `V18__dataset_manifest_publications.sql`) is a real table, and it stores publication/retry bookkeeping, not the manifest content itself.

`DatasetManifest` fields (confirmed from the record): `datasetId, datasetVersion, schemaVersion, jobId, instrumentToken, tradingSymbol, isDerivative, exchangeSegment, provider, canonicalInstrumentId, timeframe, fromTimestamp, toTimestamp, chunksSucceeded, chunksFailed, chunksPending, recordCount, completenessStatus, missingDataEvaluationStatus, missingDataSummary, jobCreatedAt, generatedAt`. `CURRENT_SCHEMA_VERSION = 2`. **Every manifest today has `datasetVersion = 1`** (hardcoded/constant) — there is **no revision-increment mechanism** at all today. This is the key fact `DATASET_VERSIONING_AND_LINEAGE.md` must design around.

`dataset_manifest_publications` columns (from `V18`): `job_id UUID, dataset_version INTEGER, completeness_status VARCHAR(16), dataset_id VARCHAR(256), status VARCHAR(16), attempt_count INTEGER, last_error TEXT, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ`; PK `(job_id, dataset_version, completeness_status)`. **No `schema_version` or `event_id` column** — `eventId` is generated at publish time only (in `DatasetManifestEvent`, not persisted in this table).

Kafka contract (confirmed): topic `marketdata.historical.dataset-manifest` (`KafkaTopicProperties`, `application.yml`); producer `KafkaDatasetManifestEventPublisher.publishEvent` keys by `event.datasetId()`; event `DatasetManifestEvent{eventId: UUID, eventType, datasetId, datasetVersion, jobId, emittedAt, manifest}`.

---

## 6. Authentication and authorization — CORRECTED (prior doc significantly understated this)

**IMPLEMENTED — not absent.**

- `spring-boot-starter-security` is a declared dependency (root `pom.xml`).
- `WebSecurityConfig` (`config/security/WebSecurityConfig.java`) defines a stateless filter chain: only `/actuator/**`, `/api/v1/auth/kite/**`, and Swagger/OpenAPI docs are public; **`.anyRequest().authenticated()`** applies to everything else, including `HistoricalController`. CSRF and CORS are both explicitly disabled (CORS being disabled means no browser cross-origin access is pre-approved for anyone, including S2/S3 if they were ever called from a browser context — irrelevant for server-to-server but worth flagging).
- `ServiceApiTokenFilter` implements a **shared static bearer-token** scheme: reads `marketdata.security.service-api-token`, matches `Authorization: Bearer <token>` in constant time, sets principal `service-client`. **If the configured token is blank, requests are not authenticated via this filter and still fall through to the `authenticated()` rule** (i.e., it fails closed, not open).
- **No per-caller identity, scopes/roles, JWT, mTLS, or API gateway.** It is a single shared secret for "any authenticated service caller" — functionally sufficient for S2/S3 calling S1 today, but it cannot distinguish "S2" from "S3" from any other caller holding the token, and provides no scoped authorization (e.g., "S3 may read features-adjacent data but not raw OHLC").

**Correction vs. prior doc:** the original `PHASE_5_API_DESIGN.md` and `PHASE_5_DECISIONS_REQUIRED.md` (D4) marked this **UNVERIFIED**, implying it might not exist. It **does exist** and is adequate as a floor, but D4 must be resolved as "extend the existing shared-token scheme with scoped tokens or leave as-is for same-trust-boundary services" rather than "design auth from scratch."

---

## 7. Flink deployment and operational model — CORRECTED

**IMPLEMENTED for streaming archive job; bounded/batch job submission NOT FOUND.**

- `docker-compose.yml` defines `flink-jobmanager` and `flink-taskmanager` on `flink:1.20.5-scala_2.12-java17`, both mounting named volume `flink-checkpoint-data` at `/opt/flink/checkpoints`.
- A third service, `flink-datalake-job-submit`, runs `flink run -d -m flink-jobmanager:8081 /opt/flink/usrlib/flink-datalake-job.jar` as a **one-shot submitter container** — it submits and exits; the job itself keeps running on the cluster. The shaded jar must be pre-built via `mvn -f flink-datalake/pom.xml package`.
- `DataLakeArchiveJob.main` builds a `StreamExecutionEnvironment`, consumes Kafka continuously, and calls `execute(...)` — this is an **always-on streaming job**, not bounded/batch. **No DataSet API usage, no bounded source, no batch-mode job exists anywhere in the repo.**
- Checkpointing: interval default `60000 ms`, `EXACTLY_ONCE`, min-pause = half interval, timeout = 5× interval, 3 tolerable failures, externalized checkpoints retained on cancel; `state.checkpoints.dir` set in compose for both cluster roles.
- **Application Mode vs. Session Mode: not explicitly configured** — submission targets an already-running JobManager (session-cluster pattern by convention), but no explicit `execution.target` setting was found.
- **No Flink SQL Gateway, Kubernetes Operator, or job scheduler** exists. The only scheduler in the system is the Spring `@Scheduled` recovery job for dataset-manifest-publication retries — unrelated to Flink job lifecycle.

**Correction vs. prior doc:** prior doc (D8) treated "how should Flink jobs be scheduled in production" as fully open. It is still open for *new* bounded jobs, but the existing streaming job's submission mechanism is concretely documented above — Phase 5 should not invent a new deployment pattern for the existing job, only decide how a *new, bounded* derivation job is run (see `FLINK_EXECUTION_AND_RECOVERY.md`).

---

## 8. Database migration inventory (confirmed, for reference)

| File | Creates |
|---|---|
| `V1__initial_schema.sql` | `market_candles_1m` and core tables |
| `V2__market_candles.sql` | `candle_corrections` |
| `V6__historical_backfill_and_archive.sql` | `historical_backfill_jobs`, `historical_chunk_executions`, archive-manifest storage |
| `V11__canonical_instrument_mapping.sql` | `canonical_instruments`, `provider_instrument_mappings` (with `effective_from`/`effective_to`), `mapping_sync_log` |
| `V13__candle_canonical_identity.sql` | adds `canonical_instrument_id` to candles |
| `V14__historical_coverage_ledger.sql` | `historical_coverage_ledger` |
| `V17__coverage_ledger_job_lineage.sql` | job-lineage fields/indexes on coverage ledger |
| `V18__dataset_manifest_publications.sql` | manifest-publication outbox |

`canonical_instruments` uses `contract_valid_from/contract_valid_to DATE` for **contract** validity, distinct from `provider_instrument_mappings.effective_from/effective_to TIMESTAMPTZ` for **mapping** validity — two different point-in-time axes that must both be respected by any new Phase 5 identity resolution code.

---

## 9. Net effect of this correction pass

No part of the original current-state analysis was fabricated; all gaps it named are real. This pass adds precision and surfaces four previously-unstated facts that change Phase 5 design:

1. No session-close flush → final partial candle of the day can be silently lost for every higher timeframe.
2. Iceberg has no instrument/timeframe partitioning at all (not just "could be better").
3. There is no `dataset_manifest` table — manifests are computed, not stored; dataset identity design must build on top of this, not assume a row to extend.
4. Authentication already exists (shared bearer token) — D4 is resolved to "extend," not "build."
