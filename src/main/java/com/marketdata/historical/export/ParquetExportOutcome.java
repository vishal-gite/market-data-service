package com.marketdata.historical.export;

import java.time.Instant;
import java.util.UUID;

/** Outcome of a completed Parquet export subprocess invocation. {@code objectKey}/{@code
 * presignedUrl} are {@code null} for a genuinely empty (zero-row) export result — see {@code
 * com.marketdata.datalake.job.ParquetExportWriter}'s "no physical file for zero rows" note. */
public record ParquetExportOutcome(
        String objectKey,
        long rowCount,
        long sizeBytes,
        boolean truncated,
        Long resolvedSnapshotId,
        String presignedUrl
) {
    public static ParquetExportOutcome empty(Long resolvedSnapshotId) {
        return new ParquetExportOutcome(null, 0, 0, false, resolvedSnapshotId, null);
    }
}
