package com.marketdata.observability.tracing;

import com.marketdata.observability.metrics.LatencyRecorder;

public final class NanoLatencyTimer implements AutoCloseable {

    private final String stageName;
    private final LatencyRecorder latencyRecorder;
    private final long startNanos;

    private NanoLatencyTimer(String stageName, LatencyRecorder latencyRecorder) {
        this.stageName = stageName;
        this.latencyRecorder = latencyRecorder;
        this.startNanos = System.nanoTime();
    }

    public static NanoLatencyTimer start(String stageName, LatencyRecorder latencyRecorder) {
        return new NanoLatencyTimer(stageName, latencyRecorder);
    }

    @Override
    public void close() {
        long elapsedNanos = System.nanoTime() - startNanos;
        latencyRecorder.recordStageLatency(stageName, elapsedNanos);
    }
}