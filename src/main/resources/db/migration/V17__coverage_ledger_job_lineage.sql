-- Batch 4.2: adds job-completion lineage to the existing historical_coverage_ledger table
-- (V14) so a reader can distinguish a row written synchronously by a backfill job's
-- completion from one written by the pre-existing scheduled reconciliation sweep.
-- Purely additive: existing rows default to 'SCHEDULED' with a NULL job id, preserving
-- their current meaning exactly.
ALTER TABLE historical_coverage_ledger
    ADD COLUMN source VARCHAR(16) NOT NULL DEFAULT 'SCHEDULED',
    ADD COLUMN source_job_id UUID;

ALTER TABLE historical_coverage_ledger
    ADD CONSTRAINT historical_coverage_ledger_source_check
        CHECK (source IN ('SCHEDULED', 'JOB_COMPLETION'));

CREATE INDEX historical_coverage_ledger_source_job_idx
    ON historical_coverage_ledger (source_job_id)
    WHERE source_job_id IS NOT NULL;
