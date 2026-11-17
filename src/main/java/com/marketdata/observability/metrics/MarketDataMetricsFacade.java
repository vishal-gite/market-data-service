package com.marketdata.observability.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class MarketDataMetricsFacade {

    private final MeterRegistry registry;
    private final PipelineLatencyTracker latencyTracker;
    private final Counter reconnectCounter;
    private final Counter qualityDropsCounter;

    public MarketDataMetricsFacade(MeterRegistry registry, PipelineLatencyTracker latencyTracker) {
        this.registry = registry;
        this.latencyTracker = latencyTracker;

        this.reconnectCounter = Counter.builder(MetricConstants.WEBSOCKET_RECONNECTS)
                .description("Total WebSocket reconnect attempts executed")
                .register(registry);

        this.qualityDropsCounter = Counter.builder(MetricConstants.QUALITY_DROPS_TOTAL)
                .description("Total ticks rejected by data quality sanity validation")
                .register(registry);
    }

    public void incrementTicksIngested(String mode) {
        registry.counter(MetricConstants.INGESTION_TICKS_TOTAL, "mode", mode).increment();
    }

    public void incrementReconnects() {
        reconnectCounter.increment();
    }

    public void incrementQualityDrops(String reason) {
        registry.counter(MetricConstants.QUALITY_DROPS_TOTAL, "reason", reason).increment();
    }

    public void recordStageLatency(String stage, long nanos) {
        latencyTracker.recordStageLatency(stage, nanos);
    }

    public void recordE2eLatency(long totalNanos) {
        latencyTracker.recordEndToEndLatency(totalNanos);
    }
}