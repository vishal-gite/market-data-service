-- Phase 5.1: Dataset Processing Foundation — immutable published dataset revisions.
--
-- One row per generation run that produced a new, materially different content revision of a
-- research_datasets scope. Immutable once status = 'PUBLISHED': a later change (new data, a
-- correction, improved coverage) never mutates a published row, it always inserts a new one
-- with revision_number + 1 and flips the prior PUBLISHED row to SUPERSEDED. See
-- docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md sections 2-4.
--
-- revision_number is allocated transactionally against research_datasets.latest_revision_number
-- (SELECT ... FOR UPDATE then insert then update) by application code — see
-- com.marketdata.historical.dataset.ResearchDatasetRevisionService. The UNIQUE constraint below
-- is the hard backstop against a race producing two rows with the same revision_number.
--
-- output_content_hash backs the no-op-refresh rule: a regeneration whose deduplicated
-- constituent content hashes identically to the latest published revision does not create a
-- new revision row at all.
--
-- Purely additive: no existing table is modified.
CREATE TABLE research_dataset_revisions (
    id                        UUID NOT NULL PRIMARY KEY,
    research_dataset_id       UUID NOT NULL REFERENCES research_datasets (id),
    revision_number           INTEGER NOT NULL,
    dataset_schema_version    INTEGER NOT NULL,
    covered_from              TIMESTAMPTZ NOT NULL,
    covered_to                TIMESTAMPTZ NOT NULL,
    completeness_status       VARCHAR(16) NOT NULL,
    output_content_hash       VARCHAR(64) NOT NULL,
    status                    VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    produced_by_job_id        UUID NOT NULL REFERENCES dataset_processing_jobs (id),
    created_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at              TIMESTAMPTZ,
    CONSTRAINT research_dataset_revisions_revision_key UNIQUE (research_dataset_id, revision_number),
    CONSTRAINT research_dataset_revisions_completeness_check
        CHECK (completeness_status IN ('COMPLETE', 'PARTIAL')),
    CONSTRAINT research_dataset_revisions_status_check
        CHECK (status IN ('PENDING', 'PUBLISHED', 'SUPERSEDED')),
    CONSTRAINT research_dataset_revisions_time_check CHECK (covered_to >= covered_from),
    CONSTRAINT research_dataset_revisions_revision_non_negative CHECK (revision_number > 0)
);

CREATE INDEX research_dataset_revisions_dataset_status_idx
    ON research_dataset_revisions (research_dataset_id, status);
