package com.marketdata.candle.model;

import java.time.Instant;
import java.util.Objects;

public record CandleKey(
        long instrumentToken,
        Instant bucketStartTime,
        TimeFrame timeFrame
) {
    public CandleKey {
        Objects.requireNonNull(bucketStartTime, "bucketStartTime cannot be null");
        Objects.requireNonNull(timeFrame, "timeFrame cannot be null");
    }
}