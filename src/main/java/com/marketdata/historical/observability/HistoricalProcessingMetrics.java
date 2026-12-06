package com.marketdata.historical.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Batch 5.7: throughput/latency/failure/retry/publication-reliability/query/export metrics for
 * the Phase 5 historical-data-processing subsystem, reusing the existing {@link MeterRegistry}
 * infrastructure (no new observability platform — mirrors {@code MicrometerCandleMetrics}'s
 * naming/structure conventions: {@code marketdata.historical.<domain>.<thing>}, counters built
 * once in the constructor where the tag set is fixed, per-call {@code registry.counter(...)}
 * lookups where a tag varies per invocation).
 */
@Component
public class HistoricalProcessingMetrics {

    private final MeterRegistry registry;

    private final Timer exportLatencyTimer;
    private final Counter exportCompletedCounter;
    private final Counter exportFailedCounter;

    private final Timer queryLatencyTimer;
    private final Counter queryCompletedCounter;
    private final Counter queryFailedCounter;

    private final ConcurrentHashMap<String, Counter> derivationOutcomeCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Counter> publicationOutcomeCounters = new ConcurrentHashMap<>();

    public HistoricalProcessingMetrics(MeterRegistry registry) {
        this.registry = registry;

        this.exportLatencyTimer = Timer.builder("marketdata.historical.export.latency")
                .description("Time taken to execute an asynchronous Parquet export job end to end")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
        this.exportCompletedCounter = Counter.builder("marketdata.historical.export.completed")
                .description("Total asynchronous Parquet export jobs completed successfully")
                .register(registry);
        this.exportFailedCounter = Counter.builder("marketdata.historical.export.failed")
                .description("Total asynchronous Parquet export jobs that failed")
                .register(registry);

        this.queryLatencyTimer = Timer.builder("marketdata.historical.query.latency")
                .description("Time taken to execute a bounded Iceberg historical candle query")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
        this.queryCompletedCounter = Counter.builder("marketdata.historical.query.completed")
                .description("Total bounded Iceberg historical candle queries completed successfully")
                .register(registry);
        this.queryFailedCounter = Counter.builder("marketdata.historical.query.failed")
                .description("Total bounded Iceberg historical candle queries that failed")
                .register(registry);
    }

    public void recordExportCompleted(long durationNanos, long rowCount) {
        exportLatencyTimer.record(durationNanos, TimeUnit.NANOSECONDS);
        exportCompletedCounter.increment();
        registry.summary("marketdata.historical.export.rows").record(rowCount);
    }

    public void recordExportFailed(long durationNanos) {
        exportLatencyTimer.record(durationNanos, TimeUnit.NANOSECONDS);
        exportFailedCounter.increment();
    }

    public void recordQueryCompleted(long durationNanos, int rowCount) {
        queryLatencyTimer.record(durationNanos, TimeUnit.NANOSECONDS);
        queryCompletedCounter.increment();
        registry.summary("marketdata.historical.query.rows").record(rowCount);
    }

    public void recordQueryFailed(long durationNanos) {
        queryLatencyTimer.record(durationNanos, TimeUnit.NANOSECONDS);
        queryFailedCounter.increment();
    }

    /** {@code outcome}: FINISHED / FAILED / CANCELED / RETRIED -- mirrors {@code FlinkJobState}
     * plus a synthetic RETRIED value for a stuck-job reclaim, so Flink job terminal-state
     * distribution and retry volume are both directly queryable. */
    public void recordDerivationOutcome(String outcome) {
        derivationOutcomeCounters.computeIfAbsent(outcome, o -> Counter.builder("marketdata.historical.derivation.outcome")
                        .tag("outcome", o)
                        .description("Derivation/reconciliation job terminal outcomes by type")
                        .register(registry))
                .increment();
    }

    /** {@code publicationType}: a short discriminator such as "research-dataset-revision",
     * "dataset-manifest", "candle-correction" distinguishing which reliable-outbox publisher
     * the outcome belongs to. */
    public void recordPublicationOutcome(String publicationType, boolean success) {
        String key = publicationType + "|" + success;
        publicationOutcomeCounters.computeIfAbsent(key, k -> Counter.builder("marketdata.historical.publication.outcome")
                        .tag("type", publicationType)
                        .tag("success", String.valueOf(success))
                        .description("Reliable Kafka publication attempt outcomes by publisher type")
                        .register(registry))
                .increment();
    }
}
