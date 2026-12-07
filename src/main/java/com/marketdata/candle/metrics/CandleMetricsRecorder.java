package com.marketdata.candle.metrics;

public interface CandleMetricsRecorder {
    void recordCandleFinalized(String timeframe);
    void recordLateTickCorrection();
    void recordSyntheticGapImputed();
    void recordAggregationLatency(long micros);

    /**
     * Recorded whenever a candle upsert is rejected because the existing persisted row at the
     * same (bucket, instrument_token, timeframe) key belongs to a different, canonically
     * distinct instrument/provider than the one being written (e.g. a live Kite instrument
     * token numerically colliding with a historical Dhan security id in the same minute
     * bucket). The write is intentionally dropped rather than silently corrupting the
     * existing row; this counter is the only signal of that drop, so it must be monitored.
     *
     * @param path "live" or "historical", identifying which upsert path detected the conflict.
     */
    void recordCrossProviderIdentityConflict(String path);

    /**
     * R1.15: recorded whenever a normal (non-corrected) live candle upsert is rejected because
     * the existing persisted row has already been corrected ({@code correction_sequence > 0}).
     * This is a distinct, expected scenario from {@link #recordCrossProviderIdentityConflict}
     * -- a stale/replayed original candle arriving after its correction was already applied --
     * and must never be allowed to silently overwrite the corrected OHLC values.
     *
     * @param path "live" or "historical", identifying which upsert path detected the replay.
     */
    void recordStaleReplayAfterCorrection(String path);
}