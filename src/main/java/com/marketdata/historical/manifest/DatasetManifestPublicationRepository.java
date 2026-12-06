package com.marketdata.historical.manifest;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Durable store for dataset-manifest publication outcomes, keyed by the logical identity
 * {@code (jobId, datasetVersion, completenessStatus)}. Backs {@link
 * DatasetManifestService#publishReliably(UUID)}'s deduplication and crash-recovery guarantees.
 */
public interface DatasetManifestPublicationRepository {

    /** Looks up the current durable row for this logical publication identity, if any exists yet. */
    Optional<DatasetManifestPublicationRecord> find(UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus);

    /**
     * Records a new publication attempt for this logical identity: inserts a new {@code PENDING}
     * row with {@code attemptCount = 1} if none exists yet, or increments {@code attemptCount} and
     * resets the row to {@code PENDING} if a prior attempt exists and is not already {@code PUBLISHED}.
     * Must never create a second row for the same logical identity (atomic upsert).
     */
    void recordAttempt(UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus, String datasetId);

    /** Marks this logical publication as confirmed delivered. Terminal; idempotent. */
    void markPublished(UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus);

    /** Marks this logical publication's most recent attempt as failed, recording the error for diagnostics. */
    void markFailed(UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus, String error);

    /**
     * Finds rows eligible for a recovery retry: status {@code PENDING} or {@code FAILED}, attempt
     * count below {@code maxAttempts}, and last updated before {@code olderThan} (so an in-flight
     * attempt isn't retried concurrently with itself).
     */
    List<DatasetManifestPublicationRecord> findRetryable(int maxAttempts, Instant olderThan);

    /**
     * Part 1 residual remediation (item 2): finds {@code PUBLISHED}/{@code COMPLETE} rows whose
     * {@code DATASET_READY} event has not yet been confirmed published, for the readiness
     * reconciliation sweep to re-evaluate.
     */
    List<DatasetManifestPublicationRecord> findPublishedAwaitingDatasetReady();

    /** Marks {@code DATASET_READY} as confirmed published for this logical identity. Idempotent. */
    void markDatasetReadyPublished(UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus);
}
