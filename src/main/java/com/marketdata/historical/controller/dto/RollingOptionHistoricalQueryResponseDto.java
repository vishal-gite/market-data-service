package com.marketdata.historical.controller.dto;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: bounded Iceberg query API response envelope for
 * rolling-option observations, mirroring {@link HistoricalCandleQueryResponseDto}. {@code
 * resolvedSnapshotId} is reported for transparency only here -- no revision-pinning layer exists
 * for rolling-option data (see {@code RollingOptionHistoricalQueryOutcome}'s javadoc).
 */
public record RollingOptionHistoricalQueryResponseDto(
        PageResponseDto<RollingOptionObservationResponseDto> page,
        Long resolvedSnapshotId,
        boolean truncated
) {
}
