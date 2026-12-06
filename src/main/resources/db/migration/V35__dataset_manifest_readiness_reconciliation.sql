-- Part 1 residual remediation (item 2 / dataset readiness reconciliation): tracks whether a
-- PUBLISHED (job_id, dataset_version, completeness_status='COMPLETE') outbox row's DATASET_READY
-- event has actually been emitted yet. Logical publication identity intentionally excludes event
-- type (see V18 rationale), so a job whose JOB_COMPLETED published successfully while
-- DATASET_READY was withheld (archive publication unconfirmed, unresolved canonical mapping,
-- incomplete coverage, or unknown Iceberg commit status -- see DatasetManifestEventFactory) would
-- otherwise never be revisited once the row reached PUBLISHED, since the existing recovery
-- scheduler's findRetryable() only selects PENDING/FAILED rows.
--
-- Purely additive: existing rows default to false (DATASET_READY not yet confirmed published),
-- which is conservative -- the reconciliation sweep simply re-evaluates them and sets this true
-- once genuinely ready, never regresses an already-true row.
ALTER TABLE dataset_manifest_publications
    ADD COLUMN dataset_ready_published BOOLEAN NOT NULL DEFAULT false;

-- Supports the readiness-reconciliation sweep's lookup of PUBLISHED/COMPLETE rows still awaiting
-- DATASET_READY; the overwhelming majority of rows (non-COMPLETE, or already dataset_ready_published)
-- are excluded from this index entirely.
CREATE INDEX dataset_manifest_publications_awaiting_ready_idx
    ON dataset_manifest_publications (updated_at)
    WHERE status = 'PUBLISHED' AND completeness_status = 'COMPLETE' AND dataset_ready_published = false;
