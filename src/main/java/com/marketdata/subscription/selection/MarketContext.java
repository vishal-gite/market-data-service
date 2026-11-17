package com.marketdata.subscription.selection;

import java.math.BigDecimal;
import java.time.Instant;

public record MarketContext(
        MarketRegime regime,
        BigDecimal niftySpot,
        BigDecimal bankNiftySpot,
        BigDecimal indiaVix,
        BigDecimal niftyExpectedMove,
        BigDecimal bankNiftyExpectedMove,
        Instant observedAt,
        String expectedMoveSource
) {
    public BigDecimal spotFor(String underlying) {
        return switch (underlying.toUpperCase()) {
            case "NIFTY" -> niftySpot;
            case "BANKNIFTY" -> bankNiftySpot;
            default -> null;
        };
    }

    public BigDecimal expectedMoveFor(String underlying) {
        return switch (underlying.toUpperCase()) {
            case "NIFTY" -> niftyExpectedMove;
            case "BANKNIFTY" -> bankNiftyExpectedMove;
            default -> null;
        };
    }
}
