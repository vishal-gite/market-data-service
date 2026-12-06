package com.marketdata.datalake.derive;

import java.time.Duration;

/**
 * flink-datalake-local mirror of {@code com.marketdata.candle.model.TimeFrame} (S1 main
 * project). Duplicated rather than shared for the same reason {@link
 * com.marketdata.datalake.model.ArchiveCandleRecord} duplicates {@code
 * HistoricalArchiveRecord}: this module is an independently built artifact with no
 * compile-time dependency on the main Spring Boot application (see {@code
 * flink-datalake/pom.xml} header comment) -- the module cannot import {@code
 * com.marketdata.candle.model.TimeFrame} directly.
 *
 * <p>Codes and durations must stay identical to the main-project enum.</p>
 */
public enum TimeFrame {
    ONE_MINUTE("1m", Duration.ofMinutes(1)),
    THREE_MINUTE("3m", Duration.ofMinutes(3)),
    FIVE_MINUTE("5m", Duration.ofMinutes(5)),
    TEN_MINUTE("10m", Duration.ofMinutes(10)),
    FIFTEEN_MINUTE("15m", Duration.ofMinutes(15)),
    THIRTY_MINUTE("30m", Duration.ofMinutes(30)),
    ONE_HOUR("1h", Duration.ofHours(1)),
    ONE_DAY("1d", Duration.ofDays(1));

    private final String code;
    private final Duration duration;

    TimeFrame(String code, Duration duration) {
        this.code = code;
        this.duration = duration;
    }

    public String getCode() {
        return code;
    }

    public Duration getDuration() {
        return duration;
    }

    public long getSeconds() {
        return duration.getSeconds();
    }

    public static TimeFrame fromCode(String code) {
        for (TimeFrame candidate : values()) {
            if (candidate.code.equals(code)) {
                return candidate;
            }
        }
        throw new IllegalArgumentException("Unknown timeframe code: " + code);
    }
}
