package com.marketdata.historical.export;

import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Idempotent lifecycle management for {@link ExportJob} rows, mirroring {@code
 * DatasetProcessingJobService}: submission resolves to a single row per idempotency key,
 * completion/failure never mutate a job that is not currently {@code RUNNING}.
 */
@Service
public class ExportJobService {

    private final ExportJobRepository repository;

    public ExportJobService(ExportJobRepository repository) {
        this.repository = repository;
    }

    /**
     * Submits (or returns the existing) export job for the given idempotency key. If a row
     * already exists and is {@code PENDING}, {@code RUNNING} or {@code COMPLETED}, returns it
     * unchanged — the caller should treat {@code COMPLETED} as "nothing further to do" and
     * {@code PENDING}/{@code RUNNING} as "already in flight, poll the existing id". A {@code
     * FAILED} row is left as-is here; retries explicitly call {@link #tryStartRunning}.
     */
    public ExportJob submitOrReturnExisting(
            UUID researchDatasetId, UUID researchDatasetRevisionId, UUID canonicalInstrumentId,
            String timeframe, Instant fromTime, Instant toTime, String idempotencyKey) {
        return repository.insertPending(
                researchDatasetId, researchDatasetRevisionId, canonicalInstrumentId, timeframe,
                fromTime, toTime, idempotencyKey);
    }

    /** Transitions a {@code PENDING}/{@code FAILED} job to {@code RUNNING} immediately before
     * subprocess invocation; returns false (caller must skip execution) if another thread/
     * instance already claimed it — duplicate-submission prevention for the async executor. */
    public boolean tryStartRunning(UUID jobId) {
        return repository.markRunning(jobId);
    }

    public void complete(
            UUID jobId, String objectKey, Long resolvedSnapshotId, long rowCount, long sizeBytes,
            boolean truncated, String downloadUrl, Instant downloadUrlExpiresAt) {
        if (!repository.markCompleted(jobId, objectKey, resolvedSnapshotId, rowCount, sizeBytes,
                truncated, downloadUrl, downloadUrlExpiresAt)) {
            throw new IllegalStateException(
                    "Cannot mark export_jobs " + jobId + " COMPLETED: no RUNNING row with that id");
        }
    }

    public void fail(UUID jobId, String failureReason) {
        if (!repository.markFailed(jobId, failureReason)) {
            throw new IllegalStateException(
                    "Cannot mark export_jobs " + jobId + " FAILED: no RUNNING row with that id");
        }
    }

    public Optional<ExportJob> findById(UUID jobId) {
        return repository.findById(jobId);
    }

    public java.util.List<ExportJob> findStuckRunning(Instant olderThan) {
        return repository.findStuckRunning(olderThan);
    }
}
