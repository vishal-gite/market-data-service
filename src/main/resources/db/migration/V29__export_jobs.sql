-- Batch 5.6: asynchronous Parquet export job lifecycle.
--
-- Mirrors dataset_processing_jobs' (V20) persisted-job-lifecycle shape
-- (PENDING -> RUNNING -> COMPLETED/FAILED, idempotency_key uniqueness, started_at/
-- completed_at timestamps) rather than inventing a new convention, per
-- docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md's "reuse the proven pattern"
-- guidance applied elsewhere in this phase.
--
-- Purely additive: no existing table is modified.
CREATE TABLE export_jobs (
    id                          UUID PRIMARY KEY,
    research_dataset_id         UUID NOT NULL REFERENCES research_datasets (id),
    research_dataset_revision_id UUID NOT NULL REFERENCES research_dataset_revisions (id),
    canonical_instrument_id     UUID NOT NULL,
    timeframe                   VARCHAR(16) NOT NULL,
    from_time                   TIMESTAMPTZ NOT NULL,
    to_time                     TIMESTAMPTZ NOT NULL,
    status                      VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    idempotency_key             VARCHAR(128) NOT NULL UNIQUE,
    object_key                  VARCHAR(512),
    resolved_snapshot_id        BIGINT,
    row_count                   BIGINT,
    size_bytes                  BIGINT,
    truncated                   BOOLEAN,
    download_url                TEXT,
    download_url_expires_at     TIMESTAMPTZ,
    failure_reason              TEXT,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at                  TIMESTAMPTZ,
    completed_at                TIMESTAMPTZ,
    CONSTRAINT export_jobs_status_check
        CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED'))
);

CREATE INDEX export_jobs_status_idx ON export_jobs (status, created_at);
CREATE INDEX export_jobs_revision_idx ON export_jobs (research_dataset_revision_id);
