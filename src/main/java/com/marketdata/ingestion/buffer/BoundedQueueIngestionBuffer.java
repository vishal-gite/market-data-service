package com.marketdata.ingestion.buffer;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded, non-blocking ingestion buffer backed by a plain {@link ArrayBlockingQueue}.
 *
 * <p><b>Naming note:</b> this class was previously named {@code BoundedDisruptorBuffer},
 * which incorrectly implied an LMAX Disruptor ring-buffer implementation. It has
 * always been a standard bounded blocking queue. It is renamed here (Option A from
 * the remediation mandate) rather than replaced with a real Disruptor, because:
 * <ul>
 *   <li>the WebSocket ingress thread only ever calls the non-blocking
 *       {@link #offer(RawPacketEnvelope)}, and the consumer side drains in batches -
 *       the classic Disruptor single-producer/single-consumer ring-buffer advantage
 *       (avoiding a lock via sequence barriers) is not exercised here because this
 *       buffer is multi-producer/multi-consumer capable by construction;</li>
 *   <li>no benchmark in this repository has shown {@code ArrayBlockingQueue} to be a
 *       measured bottleneck versus a real Disruptor for this workload;</li>
 *   <li>introducing the Disruptor dependency purely for the name would violate the
 *       mandate's "do not select a technology because its name sounds faster"
 *       rule.</li>
 * </ul>
 * If a future benchmark shows queue contention is a genuine bottleneck, revisit with
 * a real {@code com.lmax:disruptor} ring buffer and a documented before/after
 * comparison.</p>
 *
 * <p>Overflow handling: a rejected {@link #offer(RawPacketEnvelope)} is recorded via
 * {@link IngestionMetricsRecorder#recordQueueOverflowRejection()} - a distinct metric
 * from corrupt/malformed packet rejection. A queue-full frame was never inspected and
 * may have been perfectly valid; this is purely a backpressure signal, not a data
 * accuracy problem.</p>
 */
@Component
public class BoundedQueueIngestionBuffer implements IngestionRingBuffer {

    private static final Logger log = LoggerFactory.getLogger(BoundedQueueIngestionBuffer.class);

    private final ArrayBlockingQueue<RawPacketEnvelope> queue;
    private final int bufferCapacity;
    private final AtomicLong droppedPackets = new AtomicLong(0);
    private final IngestionMetricsRecorder metrics;

    public BoundedQueueIngestionBuffer(ApplicationProperties properties, IngestionMetricsRecorder metrics) {
        this.bufferCapacity = properties.ingestion().ringBufferSize();
        this.queue = new ArrayBlockingQueue<>(this.bufferCapacity);
        this.metrics = metrics;
        log.info("Initialized bounded ingestion queue with capacity: {}", bufferCapacity);
    }

    @Override
    public boolean offer(RawPacketEnvelope envelope) {
        // Non-blocking offer: WebSocket network thread must NEVER block.
        boolean success = queue.offer(envelope);
        if (!success) {
            long drops = droppedPackets.incrementAndGet();
            metrics.recordQueueOverflowRejection();
            if (drops % 1000 == 1) {
                log.error("INGESTION QUEUE OVERFLOW! Total queue-full rejections: {}. System is running behind network feed! " +
                        "This is a queue-full rejection, not a corrupt/malformed packet - the raw frame was never inspected.", drops);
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
