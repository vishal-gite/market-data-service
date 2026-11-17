package com.marketdata.quality.metrics;

import com.marketdata.quality.model.QualityViolationType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class MicrometerQualityMetrics implements QualityMetricsRecorder {

    private final MeterRegistry registry;
    private final Counter passedTicksCounter;
    private final Counter quarantinedTicksCounter;
    private final Counter duplicateTicksCounter;
    private final Timer validationLatencyTimer;
    private final AtomicLong lastPassedTickTimestampMs = new AtomicLong();

    public MicrometerQualityMetrics(MeterRegistry registry) {
        this.registry = registry;

        this.passedTicksCounter = Counter.builder("marketdata.quality.ticks.passed")
                .description("Total normalized ticks passing all quality rules")
                .register(registry);

        this.quarantinedTicksCounter = Counter.builder("marketdata.quality.ticks.quarantined")
                .description("Total corrupt ticks rejected and sent to DLQ")
                .register(registry);

        this.duplicateTicksCounter = Counter.builder("marketdata.quality.ticks.duplicates")
                .description("Total duplicate retransmitted ticks dropped")
                .register(registry);

        this.validationLatencyTimer = Timer.builder("marketdata.quality.validation.latency")
                .description("Execution latency for the quality rule evaluation pipeline")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        Gauge.builder("marketdata.quality.ticks.last.passed.timestamp.epoch.millis",
                        lastPassedTickTimestampMs, AtomicLong::get)
                .description("Epoch-millisecond timestamp of the most recent quality-passed tick")
                .register(registry);
    }

    @Override
    public void recordTickPassed() {
        passedTicksCounter.increment();
        lastPassedTickTimestampMs.set(System.currentTimeMillis());
    }

    @Override
    public void recordTickQuarantined() {
        quarantinedTicksCounter.increment();
    }

    @Override
    public void recordDuplicateDropped() {
        duplicateTicksCounter.increment();
    }

    @Override
    public void recordViolation(QualityViolationType type) {
        registry.counter("marketdata.quality.violations", "type", type.name()).increment();
    }

    @Override
    public void recordValidationExecutionNanos(long nanos) {
        validationLatencyTimer.record(nanos, TimeUnit.NANOSECONDS);
    }
}