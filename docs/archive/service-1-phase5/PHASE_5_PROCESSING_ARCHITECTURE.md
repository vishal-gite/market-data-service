# Phase 5 — Processing Architecture (PROPOSED)

Covers Batches 5.1, 5.2, 5.5 orchestration concerns. All content is **PROPOSED**; nothing here is implemented.

## 1. Boundary between ingestion and downstream processing (Batch 5.1)

The existing `BackfillTaskCoordinator`/`BackfillWorker` pipeline's responsibility ends at: fetch from provider -> validate -> upsert 1m candle -> publish archive event -> reconcile coverage -> (Phase 4.3) publish manifest. Phase 5 processing jobs are strictly **downstream consumers** of that already-persisted, already-coverage-reconciled state. A processing job never calls a provider client directly and never writes to `BackfillJobProgress`/`historical_backfill_jobs`-type ingestion tables. This boundary is enforced by:

- New processing jobs depend on `HistoricalCoverageGapDetectionService`/coverage-ledger reads and `JdbcCandleRepository`/Iceberg reads only — never on `HistoricalBackfillRepository` write methods or provider client classes.
- A processing job that finds data missing does not fetch it itself; it either (a) records the gap as `MISSING_RECOVERABLE` in a `ResearchDatasetConstituent` and stops, or (b) — only if explicitly designed as an orchestration trigger, not a data-fetch itself — submits a *new* backfill job through the existing `POST /api/v1/historical/backfill` API, exactly as a human operator would, and waits for it to complete before re-attempting assembly.

## 2. Processing job categories

| Job type | Trigger | Idempotency key | Reprocessing behavior |
|---|---|---|---|
| Timeframe derivation (3m/10m/30m/1h/1d from 1m) | Scheduled sweep, or on-demand for a requested dataset scope | `(canonicalInstrumentId, timeframe, tradingDate)` | Re-running for an already-derived, unchanged date is a no-op (checked against existing output before recomputing) — mirrors the coverage ledger's upsert-by-key pattern. |
| Correction-triggered reprocessing | Consumes `marketdata.candles.corrected` | `(canonicalInstrumentId, affectedTradingDate)` | Marks every derived timeframe + archived Iceberg partition for that instrument/date as stale; a bounded re-derivation job re-runs only that partition, never a full historical re-scan. |
| Research dataset assembly | On-demand API call (Batch 5.6) or scheduled refresh for a previously-published dataset scope | `(scopeDescription-derived hash, datasetVersion)` | Re-running with an unchanged scope and unchanged underlying coverage is a no-op; a materially changed scope produces a new `datasetVersion`, never mutates a prior version's row. |

## 3. Checkpointing, idempotency, and failure recovery

- **Timeframe derivation and dataset assembly jobs must be idempotent by construction** (same inputs -> same output, re-runnable safely), following the same principle already proven by `BackfillWorker`'s chunk-success-record-based resume — but implemented as upsert-by-natural-key rather than a sequential chunk cursor, since these are typically re-derivation over an already-bounded, already-known data range rather than an open-ended external fetch.
- **Lineage must be recorded before the job is considered successful**, not after — i.e., a `DatasetProcessingJob` row transitions to `COMPLETED` only after its `outputRefs` are durably persisted, mirroring the "persist intent before relying on async delivery" principle established in Phase 4.3's publication outbox.
- **Failure of a downstream processing job must never affect the upstream ingestion job's own terminal state** — this is a direct, explicit carry-over of the Phase 4.3 "manifest publication failure must not flip an ingestion job to failed" rule, generalized to all Phase 5 processing: timeframe-derivation failures, dataset-assembly failures, and correction-reprocessing failures are all independently observable and independently retryable, never propagated backward into `BackfillJobProgress`.

## 4. Concurrency, resource management, backpressure

- Timeframe-derivation and dataset-assembly jobs are expected to be **CPU/IO-bound batch work over bounded historical ranges**, not latency-sensitive streaming — they should run on a separate, explicitly bounded thread pool / Flink job slot allocation from the live ingestion path, so a large reprocessing run cannot starve live backfill job submission capacity (which already uses `Semaphore(maxConcurrentRequests + batchSize)` for its own backpressure).
- Where a processing job is implemented as a Flink batch job (Batch 5.2's recommended option for timeframe derivation — see `PHASE_5_TARGET_ARCHITECTURE.md` §4), it reuses the existing Flink cluster (`flink-jobmanager`/`flink-taskmanager`) already provisioned for `DataLakeArchiveJob`, submitted as a distinct job graph with its own parallelism, not sharing a single job's task slots with the always-on streaming archive job.

## 5. Flink pipeline extension detail (Batch 5.2)

The existing `DataLakeArchiveJob` (streaming, Kafka -> Iceberg, exactly-once, 60s checkpoint) is left untouched. A new, separate Flink job (or jobs) is introduced:

- **Input:** reads either Postgres `market_candles_1m` (via JDBC source) or the existing Iceberg `historical.candles` table (via Iceberg's Flink source connector) for a bounded instrument/date range — bounded, not continuous, execution mode.
- **Transform:** applies the same OHLC/volume/OI roll-up rules already proven correct by `MultiTimeFrameAggregator` (same aggregation semantics, re-implemented or shared via an extracted pure-function module if code-sharing across the `flink-datalake` module boundary is practical — see `PHASE_5_DEPENDENCY_MATRIX.md` for the module-boundary constraint this introduces, since `flink-datalake` has no shared classpath with the main app today).
- **Output:** writes to new Iceberg sibling table(s) per timeframe (or a single table with `candle_interval` added to the partition spec — exact choice is a Batch 5.3 decision) and updates the coverage ledger with new rows keyed by the new timeframe value (schema-compatible, no migration needed beyond normal row inserts).
- **Checkpointing:** since this is a bounded batch job (not continuous streaming), Flink's batch execution mode is used; checkpointing in the exactly-once-streaming sense is not applicable the same way, but job-level idempotent upsert-by-key (per §3) provides the equivalent safety net for a retried/failed run.

## 6. Multi-timeframe reconciliation rules (Batch 5.5)

- **Derivation direction:** Always derive longer timeframes from the shorter, already-validated/corrected 1m data — never derive independently from raw ticks for historical processing (ticks are not retained long-term for historical reprocessing; 1m candles are the durable base unit, consistent with existing retention: `marketdata.ticks.normalized` is 48h, while 1m candles are durably persisted).
- **Partial/boundary sessions:** a derived candle for a non-standard session (e.g., Diwali Muhurat, confirmed to exist in `NseHolidayProvider`) must use the actual special-session window (from `MarketSessionResolver`/`TradingSessionWindow`), not the standard session window, when computing "expected candle count" for coverage purposes — otherwise every special-session day will be incorrectly flagged `PARTIAL`/`MISSING` by the coverage ledger.
- **Early closures:** since no early-closure modeling was found in the existing calendar code (G-equivalent in `PHASE_5_GAP_ANALYSIS.md` §5 context), any date requiring early-closure-aware expected-count computation must be explicitly flagged in `PHASE_5_DECISIONS_REQUIRED.md` as a prerequisite decision — Phase 5 does not invent early-closure data where the platform has none today.
- **Duplicate protection:** mirrors the existing `(bucket, instrument_token, timeframe)` primary-key upsert pattern already used by `market_candles_1m` — new per-timeframe tables/partitions must use an equivalent natural-key uniqueness constraint, never rely on application-level de-duplication alone.
