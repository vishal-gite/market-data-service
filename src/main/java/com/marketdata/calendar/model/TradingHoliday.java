package com.marketdata.calendar.model;

import java.time.LocalDate;
import java.util.Objects;
import java.util.Set;

public record TradingHoliday(
        LocalDate holidayDate,
        String description,
        Set<MarketSegment> affectedSegments,
        boolean isClearingHolidayOnly
) {
    public TradingHoliday {
        Objects.requireNonNull(holidayDate, "holidayDate cannot be null");
        Objects.requireNonNull(description, "description cannot be null");
        Objects.requireNonNull(affectedSegments, "affectedSegments cannot be null");
    }

    public boolean appliesTo(MarketSegment segment) {
        return !isClearingHolidayOnly && affectedSegments.contains(segment);
    }
}