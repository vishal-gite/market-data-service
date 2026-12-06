package com.marketdata.historical.export;

import java.time.Instant;
import java.util.UUID;

/**
 * A persisted asynchronous Parquet export job (Batch 5.6; {@code export_jobs}, migration
 * {@code V29__export_jobs.sql}). One row per idempotency key; {@code objectKey}/{@code
 * resolvedSnapshotId}/{@code rowCount}/{@code sizeBytes}/{@code truncated}/{@code downloadUrl}/
 * {@code downloadUrlExpiresAt} are populated only once the export reaches {@link
 * ExportJobStatus#COMPLETED}.
 */
public record ExportJob(
        UUID id,
        UUID researchDatasetId,
        UUID researchDatasetRevisionId,
        UUID canonicalInstrumentId,
        String timeframe,
        Instant fromTime,
        Instant toTime,
        ExportJobStatus status,
        String idempotencyKey,
        String objectKey,
        Long resolvedSnapshotId,
        Long rowCount,
        Long sizeBytes,
        Boolean truncated,
        String downloadUrl,
        Instant downloadUrlExpiresAt,
        String failureReason,
        Instant createdAt,
        Instant startedAt,
        Instant completedAt
) {
}
