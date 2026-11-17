package com.marketdata.ingestion.buffer;

import com.marketdata.ingestion.model.RawPacketEnvelope;

import java.util.List;

public interface IngestionRingBuffer {
    boolean offer(RawPacketEnvelope envelope);
    int drainTo(List<RawPacketEnvelope> targetBatch, int maxElements);
    int size();
    int capacity();
    long droppedCount();
}