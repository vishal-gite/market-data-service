package com.marketdata.datalake.derive;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

/**
 * One derived higher-timeframe candle produced by {@link
 * SessionAwareTimeframeDerivationEngine}, together with the classification metadata
 * needed for Phase 5.7 lineage/observability (mandate section 3 "Missing and partial
 * candle handling" requires this be explicit, not silently absorbed into the OHLCV
 * values).
 *
 * @param partial        {@code true} when this bucket's OHLCV does not represent a full
 *                        {@code targetTimeFrame} worth of constituent 1-minute candles --
 *                        either because the trading session ended before the bucket's
 *                        natural duration elapsed (last bucket of the day for a timeframe
 *                        that does not evenly divide the session length), or because one
 *                        or more constituent 1-minute candles inside the bucket's span are
 *                        missing from the authoritative input.
 * @param constituentCount actual number of distinct 1-minute candles that fed this bucket.
 * @param expectedConstituentCount number of whole minutes the bucket's (possibly
 *                        session-capped) span covers -- the denominator against which
 *                        {@code partial} is computed.
 */
public record DerivedCandle(
        String recordId,
        String canonicalInstrumentId,
        String provider,
        long providerInstrumentToken,
        String exchange,
        String segment,
        String tradingSymbol,
        TimeFrame timeFrame,
        Instant bucketStartTime,
        Instant bucketEndTime,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        Long openInterest,
        boolean partial,
        int constituentCount,
        int expectedConstituentCount
) {
    public DerivedCandle {
        Objects.requireNonNull(recordId, "recordId");
        Objects.requireNonNull(canonicalInstrumentId, "canonicalInstrumentId");
        Objects.requireNonNull(timeFrame, "timeFrame");
        Objects.requireNonNull(bucketStartTime, "bucketStartTime");
        Objects.requireNonNull(bucketEndTime, "bucketEndTime");
    }
}
