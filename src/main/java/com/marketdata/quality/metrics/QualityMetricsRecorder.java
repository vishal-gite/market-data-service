package com.marketdata.quality.metrics;

import com.marketdata.quality.model.QualityViolationType;

public interface QualityMetricsRecorder {
    void recordTickPassed();
    void recordTickQuarantined();
    void recordDuplicateDropped();
    void recordViolation(QualityViolationType type);
    void recordValidationExecutionNanos(long nanos);
}