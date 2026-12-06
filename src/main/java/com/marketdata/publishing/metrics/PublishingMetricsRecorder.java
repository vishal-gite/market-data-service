package com.marketdata.publishing.metrics;

public interface PublishingMetricsRecorder {
    /**
     * @param eventType the category of event that was successfully published (finding #3);
     *                  required so tick, candle, and candle-correction publish-success counts
     *                  can be tracked and compared separately rather than as one shared total.
     */
    void recordPublishSuccess(PublishedEventType eventType);

    /**
     * @param eventType the category of event whose publish attempt failed (finding #3); see
     *                  {@link #recordPublishSuccess(PublishedEventType)}.
     */
    void recordPublishFailed(PublishedEventType eventType);
    void recordDroppedDueToCircuitBreaker();
    void recordPublishLatency(long latencyMicros);

    /**
     * Recorded whenever a Kafka publisher could not resolve a canonical instrument id
     * for an event and fell back to token-based partitioning (Phase 3: canonical
     * partitioning is the mandated behavior; a fallback indicates the mapping table
     * does not yet cover this instrument and should be monitored/alerted on).
     */
    void recordCanonicalIdFallback();

    /**
     * Recorded when the emergency fallback disk spool itself fails to durably persist
     * an event that already failed to publish to Kafka (finding D3). At this point the
     * event has no remaining durability path and this is a critical, alertable
     * condition, not a routine metric.
     */
    void recordSpoolWriteFailure();
}