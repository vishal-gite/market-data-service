-- Phase 5.2: minimum backward-compatible metadata for (a) deterministic authoritative
-- 1-minute candle selection in the archive/Iceberg layer when corrections or repeated
-- backfill publishes exist, and (b) durable Flink bounded-job orchestration tracking.
--
-- Purely additive: no existing column, constraint or row is modified or deleted.
-- See docs/service-1-phase5/PHASE_5_2_DATA_CONSISTENCY_CORRECTIONS.md sections 1, 3, 5, 8.

-- (a) correction_sequence: a monotonically increasing per-candle counter, incremented
-- ONLY by an explicit correction (CandleCorrectionEngine via CandleRepository.applyCorrection),
-- never by the normal live-build upsert path. 0 means "never corrected since creation" --
-- the same ordinal space used for archive_sequence on the Iceberg side (see
-- flink-datalake HistoricalCandleIcebergSchema), so a backfill-sourced row (archive_sequence
-- defaulted to 0) and an as-yet-uncorrected live row are both ordinal 0, and each confirmed
-- correction strictly increases the ordinal -- giving the derivation job a real, non-invented
-- tie-break key instead of relying on ingestion wall-clock time.
ALTER TABLE market_candles_1m
    ADD COLUMN correction_sequence INT NOT NULL DEFAULT 0;

-- (b) Flink bounded-job orchestration tracking on the existing Phase 5.1 job-lifecycle row.
-- Nullable: only set once a DatasetDerivationJob has actually been submitted to the Flink
-- session cluster / has committed an Iceberg snapshot. Needed for application-restart
-- recovery (the poller resumes from this persisted id rather than losing track of an
-- in-flight Flink job) and for verifying a claimed COMPLETED status actually corresponds to
-- real Iceberg output (table.snapshot(produced_iceberg_snapshot_id) must resolve).
ALTER TABLE dataset_processing_jobs
    ADD COLUMN flink_job_id VARCHAR(64),
    ADD COLUMN produced_iceberg_snapshot_id BIGINT;

CREATE INDEX dataset_processing_jobs_flink_job_id_idx
    ON dataset_processing_jobs (flink_job_id) WHERE flink_job_id IS NOT NULL;
