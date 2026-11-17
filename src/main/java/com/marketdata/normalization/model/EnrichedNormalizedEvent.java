package com.marketdata.normalization.model;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.ingestion.model.RawTickType;

import java.math.BigDecimal;
import java.util.Objects;

public record EnrichedNormalizedEvent(
        NormalizedTick tick,
        RawTickType sourceTickType,
        BigDecimal dayOpen,
        BigDecimal dayHigh,
        BigDecimal dayLow,
        BigDecimal previousClose,
        Integer totalBuyQuantity,
        Integer totalSellQuantity,
        OrderBookDepth orderBookDepth,
        NormalizationContext context
) {
    public EnrichedNormalizedEvent {
        Objects.requireNonNull(tick, "tick cannot be null");
        Objects.requireNonNull(sourceTickType, "sourceTickType cannot be null");
        Objects.requireNonNull(context, "context cannot be null");
    }
}