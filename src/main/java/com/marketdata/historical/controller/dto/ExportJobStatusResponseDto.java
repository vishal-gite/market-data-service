package com.marketdata.historical.controller.dto;

import com.marketdata.historical.export.ExportJob;

import java.time.Instant;
import java.util.UUID;

/** Export job status + (once {@code COMPLETED}) download URL/expiry/row-count/size/truncated. */
public record ExportJobStatusResponseDto(
        UUID exportJobId,
        UUID researchDatasetId,
        UUID researchDatasetRevisionId,
        UUID canonicalInstrumentId,
        String timeframe,
        Instant from,
        Instant to,
        String status,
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
    public static ExportJobStatusResponseDto from(ExportJob job) {
        return new ExportJobStatusResponseDto(
                job.id(), job.researchDatasetId(), job.researchDatasetRevisionId(), job.canonicalInstrumentId(),
                job.timeframe(), job.fromTime(), job.toTime(), job.status().name(), job.resolvedSnapshotId(),
                job.rowCount(), job.sizeBytes(), job.truncated(), job.downloadUrl(), job.downloadUrlExpiresAt(),
                job.failureReason(), job.createdAt(), job.startedAt(), job.completedAt());
    }
}
