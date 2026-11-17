package com.marketdata.calendar.model;

import java.time.LocalTime;

public record MarketTimingConfig(
        MarketSegment segment,
        LocalTime standardPreOpenStart,
        LocalTime standardPreOpenEnd,
        LocalTime standardTradingStart,
        LocalTime standardTradingEnd,
        LocalTime standardPostCloseEnd
) {
    public static MarketTimingConfig defaultNseFno() {
        return new MarketTimingConfig(
                MarketSegment.NSE_FNO,
                LocalTime.of(9, 0),
                LocalTime.of(9, 15),
                LocalTime.of(9, 15),
                LocalTime.of(15, 30),
                LocalTime.of(16, 0)
        );
    }

    public static MarketTimingConfig defaultNseEquity() {
        return new MarketTimingConfig(
                MarketSegment.NSE_EQUITY,
                LocalTime.of(9, 0),
                LocalTime.of(9, 8),
                LocalTime.of(9, 15),
                LocalTime.of(15, 30),
                LocalTime.of(16, 0)
        );
    }
}