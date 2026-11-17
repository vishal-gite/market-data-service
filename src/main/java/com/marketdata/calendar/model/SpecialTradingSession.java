package com.marketdata.calendar.model;

import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Objects;
import java.util.Set;

public record SpecialTradingSession(
        LocalDate sessionDate,
        LocalTime preOpenStart,
        LocalTime regularTradingStart,
        LocalTime regularTradingEnd,
        String sessionReason,
        Set<MarketSegment> segments
) {
    public SpecialTradingSession {
        Objects.requireNonNull(sessionDate, "sessionDate cannot be null");
        Objects.requireNonNull(regularTradingStart, "regularTradingStart cannot be null");
        Objects.requireNonNull(regularTradingEnd, "regularTradingEnd cannot be null");
    }
}