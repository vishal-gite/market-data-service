package com.marketdata.historical.coverage;

import java.time.Instant;

/** Raw aggregation result for one instrument/timeframe/trading-day cell before status classification. */
public record CandleDayCount(int candleCount, Instant firstCandle, Instant lastCandle) {
    public static final CandleDayCount EMPTY = new CandleDayCount(0, null, null);
}
