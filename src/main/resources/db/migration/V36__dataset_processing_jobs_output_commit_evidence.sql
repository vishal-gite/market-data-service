-- Part 1 residual remediation (item 4): replace the global pre/post Iceberg snapshot-id diff
-- heuristic in DerivationJobStatusPoller with job-specific output commit evidence. A derivation
-- batch's Flink submission now carries a per-job results file path (one JSON line per submitted
-- DerivationTaskSpec, written by the Flink job itself only after that task's own
-- IcebergRowDeltaWriter.replace() call actually committed, or recording its own failure) plus the
-- expected task count, so the poller can confirm FINISHED actually corresponds to this job's own
-- work -- not merely "some snapshot changed somewhere", which an unrelated concurrent commit
-- (e.g. another derivation job, a correction reconciliation, or compaction) could satisfy.
ALTER TABLE dataset_processing_jobs
    ADD COLUMN expected_task_count INT,
    ADD COLUMN results_file_path TEXT;
