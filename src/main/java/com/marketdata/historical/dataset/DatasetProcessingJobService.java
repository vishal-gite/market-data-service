package com.marketdata.historical.dataset;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Idempotent lifecycle management for {@link DatasetProcessingJob} rows. Start/retry resolves
 * to a single row per {@code idempotencyKey}; completion/failure never mutate a job that is not
 * currently {@code RUNNING}, and failure is recorded independently of any ingestion job's
 * status — see {@code docs/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md} section 3.
 */
@Service
public class DatasetProcessingJobService {

    private final DatasetProcessingJobRepository repository;

    public DatasetProcessingJobService(DatasetProcessingJobRepository repository) {
        this.repository = repository;
    }

    /**
     * Starts a job for the given idempotency key. If a row already exists and is
     * {@code RUNNING} or {@code COMPLETED}, returns it unchanged (the caller should treat
     * {@code COMPLETED} as "nothing to do"). If it exists and is {@code FAILED}, resets it to
     * {@code RUNNING} for a retry attempt. Otherwise inserts a new {@code RUNNING} row.
     */
    @Transactional
    public DatasetProcessingJob startOrResume(ProcessingJobType jobType, UUID researchDatasetId,
            String idempotencyKey) {
        return repository.findByIdempotencyKey(idempotencyKey)
                .map(existing -> existing.status() == ProcessingJobStatus.FAILED
                        ? repository.resetToRunning(existing.id())
                        : existing)
                .orElseGet(() -> repository.insertRunning(jobType, researchDatasetId, idempotencyKey));
    }

    /**
     * @throws IllegalStateException if {@code jobId} does not reference a currently
     *         {@code RUNNING} job (invalid/foreign id, or already-terminal job) — completion
     *         must never silently no-op.
     */
    public void complete(UUID jobId) {
        if (!repository.markCompleted(jobId)) {
            throw new IllegalStateException(
                    "Cannot mark dataset_processing_jobs " + jobId + " COMPLETED: no RUNNING row with that id");
        }
    }

    /**
     * @throws IllegalStateException if {@code jobId} does not reference a currently
     *         {@code RUNNING} job.
     */
    public void fail(UUID jobId, String failureReason) {
        if (!repository.markFailed(jobId, failureReason)) {
            throw new IllegalStateException(
                    "Cannot mark dataset_processing_jobs " + jobId + " FAILED: no RUNNING row with that id");
        }
    }

    /**
     * Records the submitted Flink cluster job id against a {@code RUNNING} row
     * (p52-flink-orchestration: duplicate-submission prevention + restart recovery).
     *
     * @throws IllegalStateException if {@code jobId} is not currently {@code RUNNING}.
     */
    public void recordFlinkJobId(UUID jobId, String flinkJobId) {
        if (!repository.recordFlinkJobId(jobId, flinkJobId)) {
            throw new IllegalStateException(
                    "Cannot record flink_job_id for dataset_processing_jobs " + jobId + ": no RUNNING row with that id");
        }
    }

    /** Records the committed Iceberg snapshot id for a {@code RUNNING} job before completion. */
    public void recordProducedSnapshot(UUID jobId, long snapshotId) {
        if (!repository.recordProducedSnapshot(jobId, snapshotId)) {
            throw new IllegalStateException(
                    "Cannot record produced_iceberg_snapshot_id for dataset_processing_jobs " + jobId
                            + ": no RUNNING row with that id");
        }
    }

    /**
     * Records the Iceberg table's current snapshot id as observed immediately before this job
     * was submitted to Flink (Task 1.9 baseline for commit verification -- see
     * {@code com.marketdata.historical.derivation.DerivationJobStatusPoller}). {@code snapshotId}
     * may be {@code null} (empty table).
     */
    public void recordPreSubmissionSnapshot(UUID jobId, Long snapshotId) {
        if (!repository.recordPreSubmissionSnapshot(jobId, snapshotId)) {
            throw new IllegalStateException(
                    "Cannot record pre_submission_iceberg_snapshot_id for dataset_processing_jobs " + jobId
                            + ": no RUNNING row with that id");
        }
    }

    /** All currently in-flight (submitted, not yet terminal) jobs of a given type — the poller's work queue. */
    public java.util.List<DatasetProcessingJob> findRunningWithFlinkJobId(ProcessingJobType jobType) {
        return repository.findRunningWithFlinkJobId(jobType);
    }

    /**
     * {@code RUNNING} jobs of the given type that never received a {@code flink_job_id} and were
     * started before {@code olderThan} (Task 1.10 recovery sweep — see {@link
     * DatasetProcessingJobRepository#findStuckRunningWithoutFlinkJobId}).
     */
    public java.util.List<DatasetProcessingJob> findStuckRunningWithoutFlinkJobId(ProcessingJobType jobType,
            java.time.Instant olderThan) {
        return repository.findStuckRunningWithoutFlinkJobId(jobType, olderThan);
    }
}
