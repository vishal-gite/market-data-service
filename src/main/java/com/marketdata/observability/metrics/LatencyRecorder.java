package com.marketdata.observability.metrics;

public interface LatencyRecorder {
    void recordStageLatency(String stageName, long latencyNanos);
    void recordEndToEndLatency(long totalNanos);
}