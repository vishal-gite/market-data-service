package com.marketdata.historical.dataset;

import java.time.Instant;
import java.util.UUID;

/**
 * One execution of a Phase 5 processing job. See {@link ProcessingJobStatus} for the
 * independence contract with ingestion-job status.
 */
public record DatasetProcessingJob(
        UUID id,
        ProcessingJobType jobType,
        UUID researchDatasetId,
        ProcessingJobStatus status,
        String idempotencyKey,
        Instant startedAt,
        Instant completedAt,
        String failureReason,
        String flinkJobId,
        Long producedIcebergSnapshotId,
        Long preSubmissionIcebergSnapshotId,
        Integer expectedTaskCount,
        String resultsFilePath,
        Instant submissionAttemptedAt
) {
}
