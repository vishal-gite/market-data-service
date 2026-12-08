package com.marketdata.historical.rollingoption;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/** REST status response DTO for {@code GET /api/v1/historical/rolling-options/jobs/{jobId}}. */
public record RollingOptionIngestionStatusResponseDto(
        UUID jobId,
        String underlyingSecurityId,
        LocalDate startDate,
        LocalDate endDate,
        int totalChunks,
        int completedChunks,
        long totalObservationsPersisted,
        double percentageComplete,
        String state,
        String errorMessage,
        Instant updatedAt
) {
    public static RollingOptionIngestionStatusResponseDto from(RollingOptionIngestionJob job) {
        return new RollingOptionIngestionStatusResponseDto(
                job.jobId(), job.underlyingSecurityId(), job.startDate(), job.endDate(),
                job.totalChunks(), job.completedChunks(), job.totalObservationsPersisted(),
                job.getPercentageComplete(), job.state().name(), job.errorMessage(), job.updatedAt());
    }
}
