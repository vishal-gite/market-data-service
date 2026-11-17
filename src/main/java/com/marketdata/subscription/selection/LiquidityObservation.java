package com.marketdata.subscription.selection;

import java.math.BigDecimal;
import java.time.Instant;

public record LiquidityObservation(
        Long volume,
        Long openInterest,
        Long oiDayHigh,
        Long oiDayLow,
        Long totalBuyQuantity,
        Long totalSellQuantity,
        BigDecimal bestBid,
        Long bestBidQuantity,
        BigDecimal bestAsk,
        Long bestAskQuantity,
        Instant observedAt,
        Instant exchangeTimestamp,
        String source,
        boolean fullDepth
) {
    public boolean hasDepth() {
        return fullDepth && bestBid != null && bestAsk != null
                && bestBidQuantity != null && bestAskQuantity != null;
    }

    public BigDecimal spread() {
        return hasDepth() && bestAsk.compareTo(bestBid) >= 0
                ? bestAsk.subtract(bestBid)
                : null;
    }
}
