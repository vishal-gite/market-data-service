package com.marketdata.candle.metrics;

public interface CandleMetricsRecorder {
    void recordCandleFinalized(String timeframe);
    void recordLateTickCorrection();
    void recordSyntheticGapImputed();
    void recordAggregationLatency(long micros);
}