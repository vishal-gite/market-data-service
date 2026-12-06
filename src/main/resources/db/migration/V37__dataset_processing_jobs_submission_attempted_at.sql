-- Part 1 residual remediation (item 6): "interrupted Flink submission" reconciliation.
--
-- submission_attempted_at is set immediately BEFORE DerivationOrchestrationService issues the
-- actual HTTP call to Flink's /jars/:id/run endpoint -- i.e. strictly before flink_job_id can
-- possibly be recorded. This lets DerivationJobRecoveryScheduler distinguish two very different
-- "RUNNING with no flink_job_id" scenarios for a stuck job:
--   * submission_attempted_at IS NULL     -> the application crashed before ever contacting
--     Flink; Flink has no knowledge of this job under any name; safe to fail+retry immediately.
--   * submission_attempted_at IS NOT NULL -> a real HTTP call was made but the process crashed
--     (or the response was lost) before flink_job_id could be persisted locally; Flink may have
--     actually accepted and started the job. Blindly failing+retrying here risks a second,
--     concurrent Flink execution of the same logical work. The job is submitted under a
--     deterministic Flink job name (see DatasetDerivationJob/FlinkRestClient), so the recovery
--     scheduler reconciles via Flink's /jobs/overview (FlinkRestClient#findJobIdByName) before
--     deciding to fail: a found job is adopted (flink_job_id recorded) instead of resubmitted.
--
-- Purely additive: no existing table is modified.
ALTER TABLE dataset_processing_jobs
    ADD COLUMN submission_attempted_at TIMESTAMPTZ;
