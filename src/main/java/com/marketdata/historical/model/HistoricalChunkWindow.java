package com.marketdata.historical.model;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record HistoricalChunkWindow(
        UUID chunkId,
        int sequenceIndex,
        Instant fromTimestamp,
        Instant toTimestamp
) {
    public HistoricalChunkWindow {
        Objects.requireNonNull(chunkId, "chunkId cannot be null");
        Objects.requireNonNull(fromTimestamp, "fromTimestamp cannot be null");
        Objects.requireNonNull(toTimestamp, "toTimestamp cannot be null");
        if (!toTimestamp.isAfter(fromTimestamp)) {
            throw new IllegalArgumentException("toTimestamp must be strictly after fromTimestamp");
        }
    }
}