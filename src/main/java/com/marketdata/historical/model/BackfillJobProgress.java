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
        Instant updatedAt
) {
    public double getPercentageComplete() {
        if (totalChunks <= 0) return 0.0;
        return ((double) completedChunks / totalChunks) * 100.0;
    }
}