package com.marketdata.historical.controller.dto;

/**
 * Batch 5.5 bounded Iceberg query API response envelope: a page of {@link
 * HistoricalCandleResponseDto} rows plus the exact Iceberg snapshot id the (whole, pre-pagination)
 * result was read from and whether the underlying bounded scan truncated a larger result set.
 * {@code resolvedSnapshotId} is the mechanism callers use to verify a revision-specific query
 * actually returned that revision's pinned data, not the table's current head.
 */
public record HistoricalCandleQueryResponseDto(
        PageResponseDto<HistoricalCandleResponseDto> page,
        Long resolvedSnapshotId,
        boolean truncated
) {
}
