package com.marketdata.ingestion.metrics;

import com.marketdata.ingestion.model.RawTickType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class MicrometerIngestionMetrics implements IngestionMetricsRecorder {

    private final MeterRegistry registry;
    private final Counter totalBytesReceived;
    private final Counter totalPacketsIngested;
    private final Counter corruptPackets;
    private final Timer pipelineLatencyTimer;

    public MicrometerIngestionMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.totalBytesReceived = Counter.builder("marketdata.ingestion.bytes.total")
                .description("Total binary bytes received from Kite WebSocket")
                .register(registry);

        this.totalPacketsIngested = Counter.builder("marketdata.ingestion.packets.total")
                .description("Total individual quote packets decoded successfully")
                .register(registry);

        this.corruptPackets = Counter.builder("marketdata.ingestion.packets.corrupt")
                .description("Total corrupted or malformed packets quarantined")
                .register(registry);

        this.pipelineLatencyTimer = Timer.builder("marketdata.ingestion.latency")
                .description("End-to-end ingestion pipeline latency from socket to normalization")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    @Override
    public void recordFrameReceived(int byteLength) {
        totalBytesReceived.increment(byteLength);
    }

    @Override
    public void recordPacketIngested(RawTickType type) {
        totalPacketsIngested.increment();
        registry.counter("marketdata.ingestion.ticks.by_type", "type", type.name()).increment();
    }

    @Override
    public void recordPacketCorrupt(String reason) {
        corruptPackets.increment();
        registry.counter("marketdata.ingestion.packets.corrupt.reasons", "reason", reason).increment();
    }

    @Override
    public void recordPipelineLatency(long latencyMicros) {
        pipelineLatencyTimer.record(latencyMicros, TimeUnit.MICROSECONDS);
    }
}