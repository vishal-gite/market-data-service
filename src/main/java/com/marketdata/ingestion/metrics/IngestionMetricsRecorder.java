package com.marketdata.ingestion.metrics;

import com.marketdata.ingestion.model.RawTickType;

public interface IngestionMetricsRecorder {
    void recordFrameReceived(int byteLength);
    void recordPacketIngested(RawTickType type);
    void recordPacketCorrupt(String reason);
    void recordPipelineLatency(long latencyMicros);
}