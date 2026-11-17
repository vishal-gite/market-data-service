package com.marketdata.common.models;

import java.util.Objects;

public record OrderBookDepth(
        DepthEntry[] bids,
        DepthEntry[] asks
) {
    public OrderBookDepth {
        Objects.requireNonNull(bids, "bids array cannot be null");
        Objects.requireNonNull(asks, "asks array cannot be null");
        if (bids.length > 5 || asks.length > 5) {
            throw new IllegalArgumentException("Depth levels cannot exceed 5 entries");
        }
    }

    public static OrderBookDepth empty() {
        DepthEntry[] emptyBids = new DepthEntry[5];
        DepthEntry[] emptyAsks = new DepthEntry[5];
        for (int i = 0; i < 5; i++) {
            emptyBids[i] = DepthEntry.EMPTY;
            emptyAsks[i] = DepthEntry.EMPTY;
        }
        return new OrderBookDepth(emptyBids, emptyAsks);
    }
}