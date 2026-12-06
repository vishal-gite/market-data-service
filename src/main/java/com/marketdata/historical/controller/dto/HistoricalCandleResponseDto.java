package com.marketdata.historical.controller.dto;

import com.marketdata.historical.query.HistoricalCandleRow;

import java.math.BigDecimal;
import java.time.Instant;

/** Batch 5.5 bounded Iceberg query API: one OHLCV/OI response row. */
public record HistoricalCandleResponseDto(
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
    public static HistoricalCandleResponseDto from(HistoricalCandleRow row) {
        return new HistoricalCandleResponseDto(
                row.bucketStartTime(), row.bucketEndTime(), row.open(), row.high(), row.low(), row.close(),
                row.volume(), row.openInterest(), row.provider(), row.timeframe());
    }
}
