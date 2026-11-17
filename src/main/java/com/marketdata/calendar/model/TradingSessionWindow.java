package com.marketdata.calendar.model;

import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZonedDateTime;

public record TradingSessionWindow(
        LocalDate date,
        MarketSegment segment,
        MarketSessionState currentState,
        LocalTime preOpenStart,
        LocalTime preOpenEnd,
        LocalTime tradingStart,
        LocalTime tradingEnd,
        LocalTime postCloseEnd,
        boolean isTradingDay
) {
    public static TradingSessionWindow closed(LocalDate date, MarketSegment segment) {
        return new TradingSessionWindow(
                date,
                segment,
                MarketSessionState.CLOSED,
                LocalTime.MIDNIGHT,
                LocalTime.MIDNIGHT,
                LocalTime.MIDNIGHT,
                LocalTime.MIDNIGHT,
                LocalTime.MIDNIGHT,
                false
        );
    }
}