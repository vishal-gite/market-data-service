-- Batch 3 (R1.09): durable expected-task identities for TIMEFRAME_DERIVATION
-- dataset_processing_jobs rows, closing the gap where only a COUNT
-- (expected_task_count) was tracked, never the task identities themselves.
--
-- Problem being closed: DerivationJobStatusPoller#verifyOutputCommitted previously only
-- compared the results file's LINE COUNT against expected_task_count before even filtering
-- blank lines -- a results file with one missing task's line and one duplicated task's line
-- could pass by coincidental count match, silently losing a task's output from verification.
-- This table lets the poller reconcile the actual set of (canonical_instrument_id,
-- trading_date) identities reported in the results file against the exact set that was
-- submitted, detecting missing/unexpected/duplicate task identities explicitly.
--
-- A new, separate table (rather than extending the existing dataset_processing_jobs row or
-- its DatasetProcessingJob record) deliberately avoids touching the 16+ existing direct
-- positional-constructor test call sites across the test suite -- see R1.09 implementation
-- notes in DerivationOrchestrationService / DerivationJobStatusPoller.
CREATE TABLE dataset_processing_job_tasks (
    job_id UUID NOT NULL,
    operation_id TEXT NOT NULL,
    canonical_instrument_id TEXT NOT NULL,
    trading_date DATE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, operation_id)
);

-- Bounded, indexed lookup of all expected tasks for a given job -- the poller's
-- reconciliation query is always scoped to exactly one job_id.
CREATE INDEX dataset_processing_job_tasks_job_idx
    ON dataset_processing_job_tasks (job_id);
