package com.marketdata.historical.dataset;

import java.util.Optional;
import java.util.UUID;

/**
 * Persistence for {@code dataset_processing_jobs}. See
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 4.
 */
public interface DatasetProcessingJobRepository {

    DatasetProcessingJob insertRunning(ProcessingJobType jobType, UUID researchDatasetId, String idempotencyKey);

    Optional<DatasetProcessingJob> findByIdempotencyKey(String idempotencyKey);

    Optional<DatasetProcessingJob> findById(UUID id);

    /** Resets a previously {@code FAILED} job back to {@code RUNNING} for a retry attempt. */
    DatasetProcessingJob resetToRunning(UUID id);

    /**
     * @return {@code true} if a row with this id was currently {@code RUNNING} and was
     *         transitioned to {@code COMPLETED}; {@code false} if no such row exists or it was
     *         not {@code RUNNING} (an invalid/foreign/already-terminal job id). Callers must
     *         not treat a {@code false} result as a silent success.
     */
    boolean markCompleted(UUID id);

    /**
     * @return {@code true} if a row with this id was currently {@code RUNNING} and was
     *         transitioned to {@code FAILED}; {@code false} otherwise (see {@link #markCompleted}).
     */
    boolean markFailed(UUID id, String failureReason);

    /**
     * Records the Flink cluster's job id for a submitted {@code RUNNING} job (p52-flink-orchestration
     * duplicate-submission prevention / application-restart recovery: the poller resumes
     * tracking this id rather than losing track of an in-flight Flink job).
     *
     * @return {@code true} if a currently {@code RUNNING} row with this id exists and was updated.
     */
    boolean recordFlinkJobId(UUID id, String flinkJobId);

    /**
     * Records the Iceberg snapshot id the job's derivation output was committed under, once
     * Flink reports terminal success (reconciliation step before marking the row {@code COMPLETED}).
     */
    boolean recordProducedSnapshot(UUID id, long snapshotId);

    /**
     * Records the Iceberg table's current snapshot id as observed immediately before this job's
     * Flink submission (Task 1.9: the baseline {@link DerivationJobStatusPoller} compares the
     * post-FINISHED snapshot id against, to confirm a new commit genuinely happened rather than
     * trusting Flink's FINISHED status alone). {@code snapshotId} may be {@code null} if the
     * table had no snapshot yet (empty table) at submission time.
     */
    boolean recordPreSubmissionSnapshot(UUID id, Long snapshotId);

    /**
     * Records the expected number of {@code DerivationTaskSpec} units submitted in this job's
     * Flink batch, and the shared-filesystem path of the per-task results file the Flink job
     * itself writes to (Part 1 residual remediation item 4). Both are persisted together at
     * submission time so {@link DerivationJobStatusPoller} can later confirm a {@code FINISHED}
     * report actually reflects this job's own complete, committed output rather than an
     * unrelated concurrent Iceberg commit.
     */
    boolean recordResultsFile(UUID id, int expectedTaskCount, String resultsFilePath);

    /**
     * Records that a Flink submission HTTP call is about to be made for this {@code RUNNING}
     * job, strictly before the call itself (Part 1 residual remediation item 6). Lets the
     * recovery scheduler distinguish "crashed before ever contacting Flink" (safe to
     * fail+retry immediately) from "a submission attempt genuinely happened and its outcome is
     * uncertain" (must reconcile via Flink before failing/retrying).
     */
    boolean recordSubmissionAttempted(UUID id);

    /** All currently {@code RUNNING} jobs of the given type that have an in-flight Flink job id
     * (i.e. have actually been submitted, not merely started/reserved) — the poller's work queue. */
    java.util.List<DatasetProcessingJob> findRunningWithFlinkJobId(ProcessingJobType jobType);

    /**
     * {@code RUNNING} jobs of the given type that have never received a {@code flink_job_id}
     * (i.e. the application crashed between {@link DatasetProcessingJobService#startOrResume}
     * and the subsequent {@code recordFlinkJobId} call, before ever submitting to Flink) and
     * were started before {@code olderThan} — these are invisible to {@link
     * #findRunningWithFlinkJobId}, since that query requires a non-null {@code flink_job_id},
     * so without this method such a row would stay {@code RUNNING} forever, permanently
     * blocking its {@code idempotency_key} from ever being retried (Task 1.10).
     */
    java.util.List<DatasetProcessingJob> findStuckRunningWithoutFlinkJobId(ProcessingJobType jobType,
            java.time.Instant olderThan);
}
