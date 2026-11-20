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

    /**
     * A3 remediation: an oversized fragmented WebSocket message was rejected for a given
     * {@code provider} ("kite"/"dhan"/"angel_one") and {@code reason} ("size_limit_exceeded"
     * while still accumulating, or "discarded_tail_after_overflow" for trailing fragments of
     * an already-rejected message) - bounded memory protection must remain observable, not a
     * silent drop indistinguishable from a healthy connection.
     */
    public void incrementOversizedFramesRejected(String provider, String reason) {
        registry.counter(MetricConstants.WEBSOCKET_OVERSIZED_FRAMES_REJECTED_TOTAL, "provider", provider, "reason", reason).increment();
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

    /** Phase 4: Redis L2 quote-cache write failed (exception on the async write path). */
    public void incrementRedisQuoteWriteFailures() {
        registry.counter(MetricConstants.REDIS_QUOTE_WRITE_FAILURES_TOTAL).increment();
    }

    /** Phase 4: an out-of-order/stale quote update was rejected to preserve monotonicity. */
    public void incrementRedisQuoteStaleRejected() {
        registry.counter(MetricConstants.REDIS_QUOTE_STALE_REJECTED_TOTAL).increment();
    }

    /** Phase 4: a quote update was accepted and durably written to Redis L2. */
    public void incrementRedisQuoteWrites() {
        registry.counter(MetricConstants.REDIS_QUOTE_WRITES_TOTAL).increment();
    }

    /**
     * E1: a normalized tick reached the in-process persistence-fan-out stage
     * ({@code PersistenceEventListener}), i.e. it is about to be written to the Redis quote
     * cache and buffered for TimescaleDB. Used by {@code PipelineConsistencyReconciliationService}
     * to compare against upstream quality-passed and downstream DB-inserted counts.
     */
    public void incrementPersistenceListenerEvents() {
        registry.counter(MetricConstants.PERSISTENCE_LISTENER_EVENTS_TOTAL).increment();
    }

    /**
     * E1: {@code count} ticks were just durably committed to TimescaleDB in a single batch
     * insert. A running total (not per-tick) so it can be compared against the persistence
     * listener's per-event count to detect an unexplained gap between "handed to the writer"
     * and "actually committed".
     */
    public void addDbInsertedTicks(long count) {
        if (count <= 0) {
            return;
        }
        registry.counter(MetricConstants.PERSISTENCE_DB_INSERTED_TOTAL).increment(count);
    }
}