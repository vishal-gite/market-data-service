package com.marketdata.historical.dhan.rollingoption;

import com.marketdata.instrument.model.OptionType;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

/**
 * A single historical observation of a Dhan ATM-relative rolling-option series.
 *
 * <p>This is deliberately <strong>not</strong> modeled as (or persisted alongside) an
 * exact-contract {@code HistoricalCandleRecord}: a rolling series point does not identify one
 * immutable options contract, it identifies "whatever contract was {@code atmOffset} strikes
 * from ATM in the {@code expirySeries} bucket on {@code observationTime}" -- the underlying
 * {@link #actualStrike()} and {@link #actualExpiry()} can differ between two adjacent
 * observations of the "same" series. Treating this as a {@code HistoricalCandleRecord} would
 * silently misattribute OHLCV data to the wrong canonical instrument identity.
 *
 * @param impliedVolatility provider-supplied IV observation (nullable -- this is Dhan's own
 *                           computed figure, not a value Service 1 calculates; must never be
 *                           backfilled, defaulted or recomputed here, see ADR-008 and the
 *                           platform's "never fabricate market data" invariant)
 */
public record RollingOptionObservation(
        String underlyingSecurityId,
        String exchangeSegment,
        RollingOptionExpirySeries expirySeries,
        int atmOffset,
        OptionType optionType,
        Instant observationTime,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        long openInterest,
        BigDecimal actualStrike,
        LocalDate actualExpiry,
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
        if (actualStrike == null) {
            throw new IllegalArgumentException("actualStrike is required (provider-resolved, never inferred)");
        }
        if (actualExpiry == null) {
            throw new IllegalArgumentException("actualExpiry is required (provider-resolved, never inferred)");
        }
        if (sourceProvider == null || sourceProvider.isBlank()) {
            sourceProvider = "DHAN";
        }
    }
}
