package com.marketdata.normalization.model;

public record NormalizationResult(
        boolean isSuccess,
        EnrichedNormalizedEvent event,
        String failureReason,
        long processingDurationNanos
) {
    public static NormalizationResult success(EnrichedNormalizedEvent event, long durationNanos) {
        return new NormalizationResult(true, event, null, durationNanos);
    }

    public static NormalizationResult failure(String reason, long durationNanos) {
        return new NormalizationResult(false, null, reason, durationNanos);
    }
}