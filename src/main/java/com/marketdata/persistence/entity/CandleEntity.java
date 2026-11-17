package com.marketdata.persistence.entity;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

public record CandleEntity(
        Instant bucket,
        long instrumentToken,
        BigDecimal openPrice,
        BigDecimal highPrice,
        BigDecimal lowPrice,
        BigDecimal closePrice,
        long volume,
        Long openInterest,
        int tickCount,
        boolean isClosed
) {
    public CandleEntity {
        Objects.requireNonNull(bucket, "bucket cannot be null");
        Objects.requireNonNull(openPrice, "openPrice cannot be null");
        Objects.requireNonNull(highPrice, "highPrice cannot be null");
        Objects.requireNonNull(lowPrice, "lowPrice cannot be null");
        Objects.requireNonNull(closePrice, "closePrice cannot be null");
    }
}