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
        Set<MarketSegment> segments,
        SpecialSessionType sessionType
) {
    public SpecialTradingSession {
        Objects.requireNonNull(sessionDate, "sessionDate cannot be null");
        Objects.requireNonNull(regularTradingStart, "regularTradingStart cannot be null");
        Objects.requireNonNull(regularTradingEnd, "regularTradingEnd cannot be null");
        if (sessionType == null) {
            sessionType = SpecialSessionType.MUHURAT;
        }
    }

    /** Legacy 6-arg form retained for existing callers; defaults to {@link SpecialSessionType#MUHURAT}. */
    public SpecialTradingSession(
            LocalDate sessionDate,
            LocalTime preOpenStart,
            LocalTime regularTradingStart,
            LocalTime regularTradingEnd,
            String sessionReason,
            Set<MarketSegment> segments
    ) {
        this(sessionDate, preOpenStart, regularTradingStart, regularTradingEnd, sessionReason, segments,
                SpecialSessionType.MUHURAT);
    }
}