package com.marketdata.instrument.model;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;

public record Instrument(
        long instrumentToken,
        UUID versionId,
        long exchangeToken,
        String tradingSymbol,
        String name,
        BigDecimal lastPrice,
        BigDecimal tickSize,
        int lotSize,
        InstrumentType instrumentType,
        String segment,
        String exchange,
        boolean isActive
) {
    public Instrument {
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(tickSize, "tickSize cannot be null");
        Objects.requireNonNull(instrumentType, "instrumentType cannot be null");
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be strictly positive");
        }
        if (lotSize < 0 || (lotSize == 0 && instrumentType != InstrumentType.INDEX)) {
            throw new IllegalArgumentException("lotSize must be positive for tradable instruments and non-negative for indices");
        }
    }
}