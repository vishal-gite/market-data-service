package com.marketdata.publishing.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Component
public class MicrometerPublishingMetrics implements PublishingMetricsRecorder {

    private static final String EVENT_TYPE_TAG = "event_type";

    private final Map<PublishedEventType, Counter> successCounters = new EnumMap<>(PublishedEventType.class);
    private final Map<PublishedEventType, Counter> failureCounters = new EnumMap<>(PublishedEventType.class);
    private final Counter droppedCounter;
    private final Counter canonicalIdFallbackCounter;
    private final Counter spoolWriteFailureCounter;
    private final Timer publishLatencyTimer;

    public MicrometerPublishingMetrics(MeterRegistry registry) {
        for (PublishedEventType eventType : PublishedEventType.values()) {
            successCounters.put(eventType, Counter.builder("marketdata.publishing.events.success")
                    .description("Total market events successfully acknowledged by Kafka broker")
                    .tag(EVENT_TYPE_TAG, eventType.tagValue())
                    .register(registry));

            failureCounters.put(eventType, Counter.builder("marketdata.publishing.events.failed")
                    .description("Total market events that encountered broker transport errors")
                    .tag(EVENT_TYPE_TAG, eventType.tagValue())
                    .register(registry));
        }

        this.droppedCounter = Counter.builder("marketdata.publishing.events.dropped")
                .description("Total real-time ticks dropped due to open circuit breaker")
                .register(registry);

        this.canonicalIdFallbackCounter = Counter.builder("marketdata.publishing.canonical_id.fallback")
                .description("Total events published with token-based partitioning because no canonical instrument id was resolvable")
                .register(registry);

        this.spoolWriteFailureCounter = Counter.builder("marketdata.publishing.spool.write_failure")
                .description("Total events for which the emergency fallback disk spool also failed, after Kafka publish failure -- event has no remaining durability path")
                .register(registry);

        this.publishLatencyTimer = Timer.builder("marketdata.publishing.latency")
                .description("End-to-end event dispatch roundtrip latency to Kafka")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    @Override
    public void recordPublishSuccess(PublishedEventType eventType) {
        successCounters.get(eventType).increment();
    }

    @Override
    public void recordPublishFailed(PublishedEventType eventType) {
        failureCounters.get(eventType).increment();
    }

    @Override
    public void recordDroppedDueToCircuitBreaker() {
        droppedCounter.increment();
    }

    @Override
    public void recordPublishLatency(long latencyMicros) {
        publishLatencyTimer.record(latencyMicros, TimeUnit.MICROSECONDS);
    }

    @Override
    public void recordCanonicalIdFallback() {
        canonicalIdFallbackCounter.increment();
    }

    @Override
    public void recordSpoolWriteFailure() {
        spoolWriteFailureCounter.increment();
    }
}