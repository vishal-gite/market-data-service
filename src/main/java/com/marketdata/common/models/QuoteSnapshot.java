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
        Instant lastUpdated
) {}