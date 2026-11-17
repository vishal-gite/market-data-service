package com.marketdata.publishing.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class MicrometerPublishingMetrics implements PublishingMetricsRecorder {

    private final Counter successCounter;
    private final Counter failureCounter;
    private final Counter droppedCounter;
    private final Timer publishLatencyTimer;

    public MicrometerPublishingMetrics(MeterRegistry registry) {
        this.successCounter = Counter.builder("marketdata.publishing.events.success")
                .description("Total market events successfully acknowledged by Kafka broker")
                .register(registry);

        this.failureCounter = Counter.builder("marketdata.publishing.events.failed")
                .description("Total market events that encountered broker transport errors")
                .register(registry);

        this.droppedCounter = Counter.builder("marketdata.publishing.events.dropped")
                .description("Total real-time ticks dropped due to open circuit breaker")
                .register(registry);

        this.publishLatencyTimer = Timer.builder("marketdata.publishing.latency")
                .description("End-to-end event dispatch roundtrip latency to Kafka")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    @Override
    public void recordPublishSuccess() {
        successCounter.increment();
    }

    @Override
    public void recordPublishFailed() {
        failureCounter.increment();
    }

    @Override
    public void recordDroppedDueToCircuitBreaker() {
        droppedCounter.increment();
    }

    @Override
    public void recordPublishLatency(long latencyMicros) {
        publishLatencyTimer.record(latencyMicros, TimeUnit.MICROSECONDS);
    }
}