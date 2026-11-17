package com.marketdata.observability.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

@Component
public class PipelineLatencyTracker implements LatencyRecorder {

    private final MeterRegistry registry;
    private final Timer e2eTimer;
    private final Map<String, Timer> stageTimers = new ConcurrentHashMap<>();

    public PipelineLatencyTracker(MeterRegistry registry) {
        this.registry = registry;
        this.e2eTimer = Timer.builder(MetricConstants.END_TO_END_LATENCY)
                .description("Total time from wire socket ingress to Kafka acknowledgement receipt")
                .publishPercentiles(0.5, 0.90, 0.99, 0.999)
                .publishPercentileHistogram(true)
                .register(registry);
    }

    @Override
    public void recordStageLatency(String stageName, long latencyNanos) {
        Timer timer = stageTimers.computeIfAbsent(stageName, name ->
                Timer.builder(MetricConstants.PIPELINE_STAGE_LATENCY)
                        .tag("stage", name)
                        .publishPercentiles(0.5, 0.90, 0.99)
                        .register(registry)
        );
        timer.record(latencyNanos, TimeUnit.NANOSECONDS);
    }

    @Override
    public void recordEndToEndLatency(long totalNanos) {
        e2eTimer.record(totalNanos, TimeUnit.NANOSECONDS);
    }
}