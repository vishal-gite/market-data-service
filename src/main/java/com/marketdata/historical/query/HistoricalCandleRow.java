package com.marketdata.historical.query;

import java.math.BigDecimal;
import java.time.Instant;

/** One OHLCV/OI candle row returned by a bounded historical Iceberg query. */
public record HistoricalCandleRow(
        Instant bucketStartTime,
        Instant bucketEndTime,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        Long openInterest,
        String provider,
        String timeframe
) {
}
