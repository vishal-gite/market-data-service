-- Phase 4.3 reliability fix: durable outbox-style tracking of dataset-manifest Kafka
-- publication attempts/outcomes, so an automatic or manual publish survives a Kafka outage
-- or application restart without creating a duplicate logical publication.
--
-- Logical identity is (job_id, dataset_version, completeness_status) rather than job_id
-- alone: a resumed job can legitimately produce more than one distinct completeness_status
-- outcome over its lifetime (e.g. PARTIAL then later COMPLETE after a resume), and each is a
-- genuinely new logical publication worth its own row. Repeated attempts for the *same*
-- outcome (e.g. a retry after a Kafka failure) upsert the same row instead of creating a new one.
--
-- Purely additive: no existing table is modified.
CREATE TABLE dataset_manifest_publications (
    job_id               UUID NOT NULL,
    dataset_version      INTEGER NOT NULL,
    completeness_status  VARCHAR(16) NOT NULL,
    dataset_id           VARCHAR(256) NOT NULL,
    status               VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    attempt_count        INTEGER NOT NULL DEFAULT 1,
    last_error           TEXT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, dataset_version, completeness_status),
    CONSTRAINT dataset_manifest_publications_status_check
        CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT dataset_manifest_publications_completeness_check
        CHECK (completeness_status IN ('COMPLETE', 'PARTIAL', 'FAILED'))
);

-- Supports the recovery scheduler's sweep for rows still needing a (re)attempt; PUBLISHED
-- rows (the overwhelming majority in steady state) are excluded from this index entirely.
CREATE INDEX dataset_manifest_publications_retryable_idx
    ON dataset_manifest_publications (updated_at)
    WHERE status <> 'PUBLISHED';
