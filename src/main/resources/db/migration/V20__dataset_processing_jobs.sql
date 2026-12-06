-- Phase 5.1: Dataset Processing Foundation — processing job tracking.
--
-- Tracks one execution of a Phase 5 processing job (timeframe derivation, correction
-- reconciliation, or compaction-extension maintenance). Deliberately independent of
-- historical_backfill_jobs.state and (in a later migration) research_dataset_revisions.status:
-- a processing-job failure must never mutate either of those — see
-- docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md section 6 and
-- docs/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md section 3.
--
-- idempotency_key implements the key defined in DATASET_VERSIONING_AND_LINEAGE.md section 4
-- (a deterministic hash of source-manifest set + job code version, or a stale-partition
-- identity for reconciliation jobs). The UNIQUE constraint on it is what makes job
-- start/retry idempotent: re-submitting the same logical unit of work resolves to the same row.
--
-- TRACKED GAP (deliberately not implemented in Phase 5.1): DATABASE_AND_KAFKA_CONTRACTS.md
-- section 6 specifies retaining terminal (COMPLETED/FAILED) rows for 90 days, then
-- archiving/deleting via a scheduled job. No such scheduler is added here — it is an
-- unapproved-scope addition for this batch. This comment is the explicit tracking of that
-- requirement until a retention job is designed/approved in a later phase.
--
-- Purely additive: no existing table is modified.
CREATE TABLE dataset_processing_jobs (
    id                    UUID NOT NULL PRIMARY KEY,
    job_type              VARCHAR(32) NOT NULL,
    research_dataset_id   UUID REFERENCES research_datasets (id),
    status                VARCHAR(16) NOT NULL DEFAULT 'RUNNING',
    idempotency_key       VARCHAR(256) NOT NULL,
    started_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at          TIMESTAMPTZ,
    failure_reason        TEXT,
    CONSTRAINT dataset_processing_jobs_idempotency_key_key UNIQUE (idempotency_key),
    CONSTRAINT dataset_processing_jobs_job_type_check
        CHECK (job_type IN ('TIMEFRAME_DERIVATION', 'CORRECTION_RECONCILIATION', 'COMPACTION_EXTENSION')),
    CONSTRAINT dataset_processing_jobs_status_check
        CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED'))
);

CREATE INDEX dataset_processing_jobs_type_status_idx ON dataset_processing_jobs (job_type, status);
