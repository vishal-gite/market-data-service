package com.marketdata.historical.model;

import java.time.Instant;
import java.util.UUID;

public record BackfillJobProgress(
        UUID jobId,
        long instrumentToken,
        String tradingSymbol,
        boolean derivative,
        HistoricalInterval interval,
        Instant startTime,
        Instant endTime,
        int totalChunks,
        int completedChunks,
        long totalCandlesPersisted,
        BackfillJobState state,
        String errorMessage,
        Instant createdAt,
        Instant updatedAt,
        /**
         * The actual historical provider ("KITE"/"DHAN") that executed this job, captured
         * once at submission time via {@code HistoricalMarketDataProvider#providerName()}.
         * {@code null} only for jobs created before this field existed (Part 1 / Task 1.3).
         * Never re-derive this from current configuration -- the configured provider can
         * change after the job ran, and manifest-building must use this durable value.
         */
        String provider
) {
    public double getPercentageComplete() {
        if (totalChunks <= 0) return 0.0;
        return ((double) completedChunks / totalChunks) * 100.0;
    }
}