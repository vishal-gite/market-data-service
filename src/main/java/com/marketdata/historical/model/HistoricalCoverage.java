package com.marketdata.historical.model;

import java.time.Instant;

public record HistoricalCoverage(
        long instrumentToken,
        long candleCount,
        long historicalCandleCount,
        long liveCandleCount,
        Instant firstCandle,
        Instant lastCandle
) {}
