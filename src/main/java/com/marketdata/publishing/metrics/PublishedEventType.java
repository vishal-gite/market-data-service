package com.marketdata.publishing.metrics;

/**
 * Distinguishes the three event categories published through {@code KafkaTickEventPublisher},
 * {@code KafkaDurableEventPublisher}, and {@code KafkaCandleCorrectionEventPublisher}
 * respectively (finding #3). These previously shared a single, untagged
 * {@code marketdata.publishing.events.success}/{@code .failed} counter, which
 * {@code PipelineConsistencyReconciliationService} compared 1:1 against the tick-only
 * {@code marketdata.quality.ticks.passed} counter -- a structurally invalid comparison once
 * any candle or correction event was also published. Tagging publish success/failure by this
 * type lets the reconciliation service isolate the tick-only slice.
 */
public enum PublishedEventType {
    TICK("tick"),
    CANDLE("candle"),
    CANDLE_CORRECTION("candle_correction");

    private final String tagValue;

    PublishedEventType(String tagValue) {
        this.tagValue = tagValue;
    }

    public String tagValue() {
        return tagValue;
    }
}
