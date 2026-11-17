package com.marketdata.common.time;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

public final class TimestampConverter {

    private static final DateTimeFormatter ISO_FORMATTER = DateTimeFormatter.ISO_INSTANT;

    private TimestampConverter() {}

    public static String toIsoString(Instant instant) {
        return instant != null ? ISO_FORMATTER.format(instant) : null;
    }

    public static Instant fromEpochSeconds(long epochSeconds) {
        return epochSeconds <= 0 ? null : Instant.ofEpochSecond(epochSeconds);
    }

    public static Instant fromEpochMillis(long epochMillis) {
        return epochMillis <= 0 ? null : Instant.ofEpochMilli(epochMillis);
    }
}