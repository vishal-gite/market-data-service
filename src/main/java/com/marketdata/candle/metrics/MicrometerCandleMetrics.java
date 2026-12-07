package com.marketdata.candle.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class MicrometerCandleMetrics implements CandleMetricsRecorder {

    private final MeterRegistry registry;
    private final Counter lateTickCorrectionsCounter;
    private final Counter syntheticGapsCounter;
    private final Timer aggregationLatencyTimer;

    public MicrometerCandleMetrics(MeterRegistry registry) {
        this.registry = registry;

        this.lateTickCorrectionsCounter = Counter.builder("marketdata.candle.corrections.lateticks")
                .description("Total late arriving ticks triggering candle modifications")
                .register(registry);

        this.syntheticGapsCounter = Counter.builder("marketdata.candle.gaps.imputed")
                .description("Total synthetic flat candles generated for illiquid intervals")
                .register(registry);

        this.aggregationLatencyTimer = Timer.builder("marketdata.candle.aggregation.latency")
                .description("Time taken to process and roll tick into active candle bucket")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    @Override
    public void recordCandleFinalized(String timeframe) {
        registry.counter("marketdata.candle.finalized", "timeframe", timeframe).increment();
    }

    @Override
    public void recordLateTickCorrection() {
        lateTickCorrectionsCounter.increment();
    }

    @Override
    public void recordSyntheticGapImputed() {
        syntheticGapsCounter.increment();
    }

    @Override
    public void recordAggregationLatency(long micros) {
        aggregationLatencyTimer.record(micros, TimeUnit.MICROSECONDS);
    }

    @Override
    public void recordCrossProviderIdentityConflict(String path) {
        registry.counter("marketdata.candle.identity.cross_provider_conflict", "path", path).increment();
    }

    @Override
    public void recordStaleReplayAfterCorrection(String path) {
        registry.counter("marketdata.candle.identity.stale_replay_after_correction", "path", path).increment();
    }
}