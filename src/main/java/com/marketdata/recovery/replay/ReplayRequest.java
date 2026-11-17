package com.marketdata.recovery.replay;

import java.time.Instant;
import java.util.Objects;

public record ReplayRequest(
        long instrumentToken,
        Instant fromTimestamp,
        Instant toTimestamp,
        boolean replayTicks,
        boolean replayCandles,
        int maxEventsPerSecond
) {
    public ReplayRequest {
        Objects.requireNonNull(fromTimestamp, "fromTimestamp cannot be null");
        Objects.requireNonNull(toTimestamp, "toTimestamp cannot be null");
        if (!toTimestamp.isAfter(fromTimestamp)) {
            throw new IllegalArgumentException("toTimestamp must be after fromTimestamp");
        }
    }
}