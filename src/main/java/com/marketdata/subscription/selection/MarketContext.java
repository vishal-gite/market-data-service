package com.marketdata.subscription.selection;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;

public record MarketContext(
        MarketRegime regime,
        BigDecimal niftySpot,
        BigDecimal bankNiftySpot,
        BigDecimal indiaVix,
        BigDecimal niftyExpectedMove,
        BigDecimal bankNiftyExpectedMove,
        Instant observedAt,
        String expectedMoveSource,
        @JsonIgnore Map<String, BigDecimal> spotsByUnderlying,
        @JsonIgnore Map<String, BigDecimal> expectedMovesByUnderlying
) {
    public MarketContext {
        spotsByUnderlying = spotsByUnderlying == null ? Map.of() : Map.copyOf(spotsByUnderlying);
        expectedMovesByUnderlying = expectedMovesByUnderlying == null ? Map.of() : Map.copyOf(expectedMovesByUnderlying);
    }

    public MarketContext(MarketRegime regime, BigDecimal niftySpot, BigDecimal bankNiftySpot, BigDecimal indiaVix,
                         BigDecimal niftyExpectedMove, BigDecimal bankNiftyExpectedMove, Instant observedAt,
                         String expectedMoveSource) {
        this(regime, niftySpot, bankNiftySpot, indiaVix, niftyExpectedMove, bankNiftyExpectedMove, observedAt,
                expectedMoveSource, Map.of(), Map.of());
    }
    public BigDecimal spotFor(String underlying) {
        String key = underlying.trim().toUpperCase(Locale.ROOT);
        return switch (key) {
            case "NIFTY" -> niftySpot;
            case "BANKNIFTY" -> bankNiftySpot;
            default -> spotsByUnderlying.get(key);
        };
    }

    public BigDecimal expectedMoveFor(String underlying) {
        String key = underlying.trim().toUpperCase(Locale.ROOT);
        return switch (key) {
            case "NIFTY" -> niftyExpectedMove;
            case "BANKNIFTY" -> bankNiftyExpectedMove;
            default -> expectedMovesByUnderlying.get(key);
        };
    }
}
