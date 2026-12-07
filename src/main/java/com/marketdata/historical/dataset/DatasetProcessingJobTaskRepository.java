package com.marketdata.historical.dataset;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

/**
 * Batch 3 / R1.09: durable expected-task identities for {@code TIMEFRAME_DERIVATION} {@code
 * dataset_processing_jobs}, backed by {@code dataset_processing_job_tasks} (migration
 * {@code V39}). Lets {@link DerivationJobStatusPoller} reconcile the exact set of tasks a
 * derivation job was submitted with against the exact set of tasks its results file actually
 * reports, detecting missing/unexpected/duplicate task identities -- not merely a coincidental
 * line-count match against {@code expected_task_count}.
 *
 * <p>A new, separate table deliberately avoids extending the {@link DatasetProcessingJob} record
 * itself (which would force touching its 16+ existing direct positional-constructor test call
 * sites for an unrelated-refactoring change).</p>
 */
public interface DatasetProcessingJobTaskRepository {

    /** One expected task identity submitted as part of a derivation job. */
    record ExpectedTask(String operationId, String canonicalInstrumentId, LocalDate tradingDate) {
    }

    /**
     * Persists the exact set of tasks submitted for {@code jobId}. Idempotent: re-recording the
     * same {@code (jobId, operationId)} pair (e.g. a retried submission) is a no-op, not a
     * duplicate or constraint violation.
     */
    void insertExpectedTasks(UUID jobId, List<ExpectedTask> tasks);

    /** All expected task identities for {@code jobId}, empty if none were ever recorded (e.g. a legacy job). */
    List<ExpectedTask> findExpectedTasks(UUID jobId);
}
