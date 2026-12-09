package com.marketdata.historical.controller.dto;

import com.marketdata.historical.query.RollingOptionObservationRow;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: bounded Iceberg query API response row for archived
 * rolling-option observations, mirroring {@link HistoricalCandleResponseDto}'s role for candles.
 */
public record RollingOptionObservationResponseDto(
        String recordId,
        String rollingSeriesId,
        String datasetCategory,
        String sourceProvider,
        String underlyingSecurityId,
        String exchangeSegment,
        String instrumentType,
        String expiryFlag,
        int expiryCode,
        String strikeLabel,
        String optionType,
        Instant observationTime,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        Long volume,
        Long openInterest,
        BigDecimal actualStrike,
        BigDecimal underlyingSpot,
        BigDecimal impliedVolatility,
        String sourceJobId,
        String sourceChunkId,
        Instant ingestedAt,
        int schemaVersion,
        int intervalMinutes
) {
    public static RollingOptionObservationResponseDto from(RollingOptionObservationRow row) {
        return new RollingOptionObservationResponseDto(
                row.recordId(), row.rollingSeriesId(), row.datasetCategory(), row.sourceProvider(),
                row.underlyingSecurityId(), row.exchangeSegment(), row.instrumentType(), row.expiryFlag(),
                row.expiryCode(), row.strikeLabel(), row.optionType(), row.observationTime(),
                row.open(), row.high(), row.low(), row.close(), row.volume(), row.openInterest(),
                row.actualStrike(), row.underlyingSpot(), row.impliedVolatility(),
                row.sourceJobId(), row.sourceChunkId(), row.ingestedAt(), row.schemaVersion(), row.intervalMinutes());
    }
}
