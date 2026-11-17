package com.marketdata.historical.chunk;

import com.marketdata.historical.controller.exception.InvalidDateRangeException;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;

@Component
public class DateWindowValidator {

    private final Clock clock;

    public DateWindowValidator(Clock clock) {
        this.clock = clock;
    }

    public void validate(Instant from, Instant to) {
        if (from == null || to == null) {
            throw new InvalidDateRangeException("Historical time bounds cannot be null");
        }
        if (!to.isAfter(from)) {
            throw new InvalidDateRangeException(String.format("Invalid date range: 'from' [%s] must be before 'to' [%s]", from, to));
        }
        Instant now = clock.instant();
        if (from.isAfter(now)) {
            throw new InvalidDateRangeException("Historical query 'from' date cannot be positioned in the future");
        }
        if (to.isAfter(now)) {
            throw new InvalidDateRangeException("Historical query 'to' date cannot be positioned in the future");
        }
    }
}