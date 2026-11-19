package com.marketdata.common.models;

import java.math.BigDecimal;
import java.time.Instant;

public record QuoteSnapshot(
        long instrumentToken,
        BigDecimal lastPrice,
        BigDecimal changePercent,
        Long volume,
        Long openInterest,
        BigDecimal highPrice,
        BigDecimal lowPrice,
        BigDecimal openPrice,
        BigDecimal closePrice,
        Instant lastUpdated,
        // Phase 4: canonical instrument identity (Phase 1 mapping), nullable on a resolver
        // cache miss -- never a hard failure. See CanonicalInstrumentIdResolver.
        String canonicalInstrumentId
) {

    /** Backward-compatible constructor for callers predating Phase 4 canonical-id enrichment. */
    public QuoteSnapshot(
            long instrumentToken,
            BigDecimal lastPrice,
            BigDecimal changePercent,
            Long volume,
            Long openInterest,
            BigDecimal highPrice,
            BigDecimal lowPrice,
            BigDecimal openPrice,
            BigDecimal closePrice,
            Instant lastUpdated
    ) {
        this(instrumentToken, lastPrice, changePercent, volume, openInterest, highPrice, lowPrice,
                openPrice, closePrice, lastUpdated, null);
    }

    public QuoteSnapshot withCanonicalInstrumentId(String canonicalInstrumentId) {
        return new QuoteSnapshot(instrumentToken, lastPrice, changePercent, volume, openInterest,
                highPrice, lowPrice, openPrice, closePrice, lastUpdated, canonicalInstrumentId);
    }
}