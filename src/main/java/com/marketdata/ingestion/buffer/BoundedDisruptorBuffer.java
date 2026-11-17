package com.marketdata.ingestion.buffer;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class BoundedDisruptorBuffer implements IngestionRingBuffer {

    private static final Logger log = LoggerFactory.getLogger(BoundedDisruptorBuffer.class);

    private final ArrayBlockingQueue<RawPacketEnvelope> queue;
    private final int bufferCapacity;
    private final AtomicLong droppedPackets = new AtomicLong(0);

    public BoundedDisruptorBuffer(ApplicationProperties properties) {
        this.bufferCapacity = properties.ingestion().ringBufferSize();
        this.queue = new ArrayBlockingQueue<>(this.bufferCapacity);
        log.info("Initialized Ingestion Ring Buffer with capacity: {}", bufferCapacity);
    }

    @Override
    public boolean offer(RawPacketEnvelope envelope) {
        // Non-blocking offer: WebSocket network thread must NEVER block
        boolean success = queue.offer(envelope);
        if (!success) {
            long drops = droppedPackets.incrementAndGet();
            if (drops % 1000 == 1) {
                log.error("INGESTION BUFFER OVERFLOW! Total dropped frames: {}. System is running behind network feed!", drops);
            }
        }
        return success;
    }

    @Override
    public int drainTo(List<RawPacketEnvelope> targetBatch, int maxElements) {
        return queue.drainTo(targetBatch, maxElements);
    }

    @Override
    public int size() {
        return queue.size();
    }

    @Override
    public int capacity() {
        return bufferCapacity;
    }

    @Override
    public long droppedCount() {
        return droppedPackets.get();
    }
}