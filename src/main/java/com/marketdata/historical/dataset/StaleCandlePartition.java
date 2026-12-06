package com.marketdata.historical.dataset;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/**
 * A row of the {@code stale_candle_partitions} ledger. See
 * {@code docs/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md} Part 2.
 */
public record StaleCandlePartition(
        long instrumentToken,
        LocalDate tradingDate,
        String timeframe,
        Instant firstMarkedAt,
        Instant lastMarkedAt,
        int correctionCount,
        StalePartitionStatus status,
        long generation,
        Long claimedGeneration,
        String lastCorrectionEventId,
        Instant reconciledAt,
        UUID reconciledByJobId
) {
}
