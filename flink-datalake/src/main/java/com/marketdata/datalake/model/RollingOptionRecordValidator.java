package com.marketdata.datalake.model;

import java.util.Optional;

/**
 * Independent Flink-side re-validation of each rolling-option observation record before it is
 * written to Parquet/Iceberg (Batch 8, closes KI-50) -- mirrors {@link ArchiveRecordValidator}'s
 * "never trust the upstream producer blindly" rationale.
 *
 * <p>Unlike {@link ArchiveRecordValidator}, most market-data fields here are optional by design
 * (see {@link ArchiveRollingOptionRecord}'s javadoc): a {@code null} open/high/low/close/volume/
 * openInterest/actualStrike/underlyingSpot/impliedVolatility is valid and simply means that field
 * was not requested from the provider. Only genuinely invalid values (negative quantities, an
 * inverted OHLC relationship when all four happen to be present) are rejected.
 */
public final class RollingOptionRecordValidator {

    private RollingOptionRecordValidator() {
    }

    public static Optional<String> validate(ArchiveRollingOptionRecord record) {
        if (record.getSchemaVersion() <= 0) {
            return Optional.of("missing or non-positive schemaVersion");
        }
        if (record.getSchemaVersion() > 1) {
            return Optional.of("unsupported schemaVersion " + record.getSchemaVersion() + " (this job only understands version 1)");
        }
        if (isBlank(record.getRecordId())) {
            return Optional.of("missing recordId");
        }
        if (isBlank(record.getRollingSeriesId())) {
            return Optional.of("missing rollingSeriesId (never archiving an unidentified rolling series)");
        }
        if (isBlank(record.getDatasetCategory())) {
            return Optional.of("missing datasetCategory (required to distinguish rolling-option data from exact-contract candles)");
        }
        if (isBlank(record.getSourceProvider())) {
            return Optional.of("missing sourceProvider");
        }
        if (isBlank(record.getUnderlyingSecurityId()) || isBlank(record.getExchangeSegment())
                || isBlank(record.getInstrumentType())) {
            return Optional.of("missing underlyingSecurityId/exchangeSegment/instrumentType");
        }
        if (isBlank(record.getExpiryFlag())) {
            return Optional.of("missing expiryFlag");
        }
        if (isBlank(record.getStrikeLabel())) {
            return Optional.of("missing strikeLabel (the rolling relative-strike selection rule)");
        }
        if (isBlank(record.getOptionType())) {
            return Optional.of("missing optionType");
        }
        if (record.getObservationTime() == null) {
            return Optional.of("missing observationTime");
        }
        if (isBlank(record.getSourceJobId()) || isBlank(record.getSourceChunkId())) {
            return Optional.of("missing sourceJobId/sourceChunkId (every archived observation must be traceable to its ingestion job and chunk)");
        }
        if (record.getIntervalMinutes() <= 0) {
            return Optional.of("missing or non-positive intervalMinutes (required to know the series' observation frequency)");
        }
        if (isBlank(record.getRecordId())) {
            return Optional.of("missing recordId");
        }
        if (record.getVolume() != null && record.getVolume() < 0) {
            return Optional.of("negative volume");
        }
        if (record.getOpenInterest() != null && record.getOpenInterest() < 0) {
            return Optional.of("negative openInterest");
        }
        if (hasNegative(record.getOpen()) || hasNegative(record.getHigh())
                || hasNegative(record.getLow()) || hasNegative(record.getClose())) {
            return Optional.of("negative OHLC price");
        }
        if (hasNegative(record.getActualStrike())) {
            return Optional.of("negative actualStrike");
        }
        if (hasNegative(record.getUnderlyingSpot())) {
            return Optional.of("negative underlyingSpot");
        }
        if (hasNegative(record.getImpliedVolatility())) {
            return Optional.of("negative impliedVolatility");
        }
        // Only enforce the OHLC relationship when every field happens to have been
        // requested and populated -- a partial subset (e.g. close-only) is a legitimate
        // configuration and has no "relationship" to validate.
        if (record.getOpen() != null && record.getHigh() != null
                && record.getLow() != null && record.getClose() != null) {
            if (record.getHigh().compareTo(record.getOpen()) < 0 || record.getHigh().compareTo(record.getClose()) < 0
                    || record.getHigh().compareTo(record.getLow()) < 0
                    || record.getLow().compareTo(record.getOpen()) > 0 || record.getLow().compareTo(record.getClose()) > 0) {
                return Optional.of("invalid OHLC relationship (high must be >= open/low/close; low must be <= open/close)");
            }
        }
        return Optional.empty();
    }

    private static boolean hasNegative(java.math.BigDecimal value) {
        return value != null && value.signum() < 0;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
