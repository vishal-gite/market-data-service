package com.marketdata.candle.model;

import java.time.Duration;

public enum TimeFrame {
    ONE_MINUTE("1m", Duration.ofMinutes(1), 60),
    THREE_MINUTE("3m", Duration.ofMinutes(3), 180),
    FIVE_MINUTE("5m", Duration.ofMinutes(5), 300),
    TEN_MINUTE("10m", Duration.ofMinutes(10), 600),
    FIFTEEN_MINUTE("15m", Duration.ofMinutes(15), 900),
    THIRTY_MINUTE("30m", Duration.ofMinutes(30), 1800),
    ONE_HOUR("1h", Duration.ofHours(1), 3600),
    ONE_DAY("1d", Duration.ofDays(1), 86400);

    private final String code;
    private final Duration duration;
    private final int seconds;

    TimeFrame(String code, Duration duration, int seconds) {
        this.code = code;
        this.duration = duration;
        this.seconds = seconds;
    }

    public String getCode() {
        return code;
    }

    public Duration getDuration() {
        return duration;
    }

    public int getSeconds() {
        return seconds;
    }

    /** Resolves the enum constant whose {@link #getCode()} matches, e.g. {@code "5m"} -&gt; {@link #FIVE_MINUTE}. */
    public static TimeFrame fromCode(String code) {
        for (TimeFrame candidate : values()) {
            if (candidate.code.equals(code)) {
                return candidate;
            }
        }
        throw new IllegalArgumentException("Unknown timeframe code: " + code);
    }
}