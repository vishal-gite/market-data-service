package com.marketdata.ingestion.service;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.IngestionStats;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class MarketDataIngestionServiceImpl implements MarketDataIngestionService {

    private static final Logger log = LoggerFactory.getLogger(MarketDataIngestionServiceImpl.class);

    private final IngestionRingBuffer ringBuffer;
    private final IngestionMetricsRecorder metrics;
    private final LiveGatewayOwnership ownership;

    public MarketDataIngestionServiceImpl(
            IngestionRingBuffer ringBuffer,
            IngestionMetricsRecorder metrics,
            LiveGatewayOwnership ownership
    ) {
        this.ringBuffer = ringBuffer;
        this.metrics = metrics;
        this.ownership = ownership;
    }

    @Override
    public void handleIncomingBinaryFrame(byte[] payload, String connectionId) {
        if (payload == null || payload.length == 0) {
            return;
        }
        handleIncomingBinarySlice(payload, 0, payload.length, connectionId);
    }

    @Override
    public void handleIncomingBinarySlice(byte[] payload, int offset, int length, String connectionId) {
        if (!ownership.acceptsLiveWork()) {
            metrics.recordUnownedGatewayFrameRejected();
            return;
        }
        metrics.recordFrameReceived(length);

        RawPacketEnvelope envelope = new RawPacketEnvelope(
                payload,
                offset,
                length,
                System.nanoTime(),
                java.time.Instant.now(),
                connectionId
        );

        // Enqueue into lock-free ring buffer
        boolean queued = ringBuffer.offer(envelope);
        if (!queued) {
            metrics.recordPacketCorrupt("RING_BUFFER_DROPPED");
        }
    }

    @Override
    public IngestionStats getLiveIngestionStats() {
        return new IngestionStats(
                ringBuffer.size(),
                ringBuffer.capacity(),
                ringBuffer.droppedCount(),
                ((double) ringBuffer.size() / ringBuffer.capacity()) * 100.0
        );
    }
}