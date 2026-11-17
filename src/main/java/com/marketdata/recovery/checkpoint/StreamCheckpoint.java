package com.marketdata.recovery.checkpoint;

import java.time.Instant;
import java.util.Objects;

public record StreamCheckpoint(
        long instrumentToken,
        Instant lastTickTime,
        Instant lastCandleBucket,
        long lastCumulativeVolume,
        long lastOpenInterest,
        String instanceId,
        Instant updatedAt
) {
    public StreamCheckpoint {
        Objects.requireNonNull(lastTickTime, "lastTickTime cannot be null");
        Objects.requireNonNull(instanceId, "instanceId cannot be null");
        Objects.requireNonNull(updatedAt, "updatedAt cannot be null");
    }

    public StreamCheckpoint withCandleBucket(Instant bucketStart, Instant now) {
        Instant latestCandleBucket = lastCandleBucket == null || bucketStart.isAfter(lastCandleBucket)
                ? bucketStart
                : lastCandleBucket;
        return new StreamCheckpoint(
                this.instrumentToken,
                this.lastTickTime,
                latestCandleBucket,
                this.lastCumulativeVolume,
                this.lastOpenInterest,
                this.instanceId,
                now
        );
    }
}