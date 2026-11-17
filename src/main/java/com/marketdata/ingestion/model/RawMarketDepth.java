package com.marketdata.ingestion.model;

public record RawMarketDepth(
        RawDepthLevel[] buyLevels,
        RawDepthLevel[] sellLevels
) {
    public RawMarketDepth {
        if (buyLevels != null && buyLevels.length > 5) {
            throw new IllegalArgumentException("Depth levels cannot exceed 5");
        }
        if (sellLevels != null && sellLevels.length > 5) {
            throw new IllegalArgumentException("Depth levels cannot exceed 5");
        }
    }
}