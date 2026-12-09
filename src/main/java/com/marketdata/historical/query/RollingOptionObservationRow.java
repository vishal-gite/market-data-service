package com.marketdata.historical.query;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: one archived rolling-option observation row
 * returned by a bounded historical Iceberg query, mirroring {@link HistoricalCandleRow}'s role
 * for the candle query path. Carries every field preserved by {@code RollingOptionIcebergSchema}
 * so Service 2/3 consumers never need an operational-database join to recover series identity,
 * provenance or capture metadata (see {@code RollingOptionArchiveEvent}'s javadoc for why {@code
 * intervalMinutes} specifically cannot be recovered from {@code rollingSeriesId} alone).
 */
public record RollingOptionObservationRow(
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
}
