package com.marketdata.historical.dhan.rollingoption;

import com.marketdata.instrument.model.OptionType;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * A single historical observation of a Dhan ATM-relative rolling-option series.
 *
 * <p>This is deliberately <strong>not</strong> modeled as (or persisted alongside) an
 * exact-contract {@code HistoricalCandleRecord}: a rolling series point does not identify one
 * immutable options contract, it identifies "whatever contract matched {@code strike} relative
 * to ATM in the {@code expiryFlag}/{@code expiryCode} bucket on {@code observationTime}" -- the
 * underlying contract can differ between two adjacent observations of the "same" series.
 * Treating this as a {@code HistoricalCandleRecord} would silently misattribute OHLCV data to
 * the wrong canonical instrument identity.
 *
 * <p>Every data field here is nullable by design and populated only when the corresponding
 * {@link RollingOptionDataField} was present in the originating
 * {@link RollingOptionSeriesRequest#requiredData()}: a null means "not requested", never
 * "missing/zero" (see the platform's "never fabricate market data" invariant).
 * {@link #actualStrike()} is the provider-resolved strike (only populated when
 * {@link RollingOptionDataField#STRIKE} was requested). This endpoint's verified
 * {@code requiredData} vocabulary has <strong>no</strong> selectable "expiry" field, so the
 * actual resolved expiry/contract identity of each observation is not obtainable from this
 * endpoint and is deliberately not modeled here -- do not infer it from
 * {@code expiryFlag}/{@code expiryCode}.
 *
 * @param impliedVolatility provider-supplied IV observation (nullable -- this is Dhan's own
 *                           computed figure, not a value Service 1 calculates; must never be
 *                           backfilled, defaulted or recomputed here, see ADR-008 and the
 *                           platform's "never fabricate market data" invariant)
 */
public record RollingOptionObservation(
        String underlyingSecurityId,
        String exchangeSegment,
        String instrumentType,
        RollingOptionExpiryFlag expiryFlag,
        int expiryCode,
        String strike,
        OptionType optionType,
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
        String sourceProvider
) {
    public RollingOptionObservation {
        if (underlyingSecurityId == null || underlyingSecurityId.isBlank()) {
            throw new IllegalArgumentException("underlyingSecurityId is required");
        }
        if (observationTime == null) {
            throw new IllegalArgumentException("observationTime is required");
        }
        if (sourceProvider == null || sourceProvider.isBlank()) {
            sourceProvider = "DHAN";
        }
    }
}
