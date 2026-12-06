package com.marketdata.historical.manifest;

import java.time.Instant;
import java.util.UUID;

/**
 * A single row of the {@code dataset_manifest_publications} outbox table: the durable record of
 * one logical dataset-manifest publication attempt/outcome.
 *
 * @param jobId              the historical backfill job this manifest was built from.
 * @param datasetVersion     the manifest's {@code datasetVersion} (currently always {@code 1};
 *                           kept distinct from {@code schemaVersion} and {@code attemptCount} —
 *                           see {@link DatasetManifestService#publishReliably(UUID)} javadoc).
 * @param completenessStatus part of the logical identity: a resumed job can legitimately produce
 *                           more than one distinct {@code completenessStatus} outcome over its
 *                           lifetime, and each is tracked as its own row.
 * @param datasetId          the human-readable dataset identifier, stored for diagnostics only
 *                           (not part of the identity/dedup key).
 * @param status             current durable state; see {@link DatasetManifestPublicationStatus}.
 * @param attemptCount       number of publish attempts made for this logical identity so far.
 * @param lastError          last recorded failure message, or {@code null} if never failed.
 * @param createdAt          when this row was first created (first attempt).
 * @param updatedAt          when this row was last updated.
 * @param datasetReadyPublished whether {@code DATASET_READY} has actually been confirmed
 *                           published for this logical identity (Part 1 residual remediation
 *                           item 2) -- distinct from {@code status == PUBLISHED}, which only
 *                           confirms {@code JOB_COMPLETED} delivery. See {@link
 *                           DatasetManifestPublicationRecoveryScheduler#reconcileDatasetReadiness()}.
 */
public record DatasetManifestPublicationRecord(
        UUID jobId,
        int datasetVersion,
        DatasetCompletenessStatus completenessStatus,
        String datasetId,
        DatasetManifestPublicationStatus status,
        int attemptCount,
        String lastError,
        Instant createdAt,
        Instant updatedAt,
        boolean datasetReadyPublished
) {
}
