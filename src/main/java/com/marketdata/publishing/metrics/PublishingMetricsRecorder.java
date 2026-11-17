package com.marketdata.publishing.metrics;

public interface PublishingMetricsRecorder {
    void recordPublishSuccess();
    void recordPublishFailed();
    void recordDroppedDueToCircuitBreaker();
    void recordPublishLatency(long latencyMicros);
}