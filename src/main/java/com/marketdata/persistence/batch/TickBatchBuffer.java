package com.marketdata.persistence.batch;

import com.marketdata.persistence.entity.TickEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class TickBatchBuffer {

    private static final Logger log = LoggerFactory.getLogger(TickBatchBuffer.class);

    private final BlockingQueue<TickEntity> queue;
    private final ConcurrentLinkedDeque<TickEntity> unspooledEmergencyBuffer = new ConcurrentLinkedDeque<>();
    private final AtomicInteger emergencyBufferedCount = new AtomicInteger(0);
    private final int batchFlushSize;
    private final int maxEmergencyCapacity;
    private final AtomicLong droppedTicksCounter = new AtomicLong(0);
    private final AtomicBoolean failStopActive = new AtomicBoolean(false);

    public TickBatchBuffer(
            @Value("${marketdata.buffer.batch-flush-size:1000}") int batchFlushSize,
            @Value("${marketdata.ingestion.ring-buffer-size:65536}") int queueCapacity
    ) {
        this.batchFlushSize = batchFlushSize;
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        this.maxEmergencyCapacity = Math.max(queueCapacity, batchFlushSize * 16);
    }

    public boolean enqueue(TickEntity tickEntity) {
        if (failStopActive.get()) {
            log.error("FAIL-STOP BACKPRESSURE ACTIVE: Both TimescaleDB and disk spool are unavailable. Rejecting new tick for token {} until emergency buffer recovers.",
                    tickEntity.instrumentToken());
            return false;
        }

        boolean offered = queue.offer(tickEntity);
        if (!offered) {
            try {
                offered = queue.offer(tickEntity, 5, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                offered = false;
            }
        }

        if (!offered) {
            long dropped = droppedTicksCounter.incrementAndGet();
            if (dropped == 1 || dropped % 500 == 0) {
                log.error("CRITICAL BACKPRESSURE: Primary tick batch buffer full (capacity={})! Overflow count={}",
                        queue.size(), dropped);
            }
        }
        return offered;
    }

    /**
     * Preserves an entire failed batch when both DB write and disk spooling fail.
     * Any records that do not fit into the primary queue are retained in the emergency overflow buffer
     * so partial requeues never silently drop accepted market data.
     */
    public int requeueBatch(Collection<TickEntity> batch) {
        if (batch == null || batch.isEmpty()) {
            return 0;
        }
        int preservedCount = 0;
        int overflowedToEmergency = 0;

        for (TickEntity tick : batch) {
            if (queue.offer(tick)) {
                preservedCount++;
            } else if (emergencyBufferedCount.get() < maxEmergencyCapacity) {
                unspooledEmergencyBuffer.addLast(tick);
                emergencyBufferedCount.incrementAndGet();
                preservedCount++;
                overflowedToEmergency++;
            } else {
                droppedTicksCounter.incrementAndGet();
            }
        }

        if (overflowedToEmergency > 0 || preservedCount < batch.size()) {
            failStopActive.set(true);
            log.error("FAIL-STOP ACTIVATED: DB + Spool failure required preserving {} records in emergency overflow buffer (totalPreserved={}/{}).",
                    overflowedToEmergency, preservedCount, batch.size());
        }
        return preservedCount;
    }

    public List<TickEntity> drainBatch() {
        List<TickEntity> batch = new ArrayList<>(batchFlushSize);

        // Always drain emergency unspooled records first
        while (batch.size() < batchFlushSize) {
            TickEntity emergencyTick = unspooledEmergencyBuffer.pollFirst();
            if (emergencyTick == null) {
                break;
            }
            emergencyBufferedCount.decrementAndGet();
            batch.add(emergencyTick);
        }

        int remainingSlots = batchFlushSize - batch.size();
        if (remainingSlots > 0) {
            queue.drainTo(batch, remainingSlots);
        }

        if (unspooledEmergencyBuffer.isEmpty() && failStopActive.get()) {
            failStopActive.set(false);
            log.info("Emergency overflow buffer drained; clearing fail-stop backpressure state.");
        }

        return batch;
    }

    public boolean isFailStopActive() {
        return failStopActive.get();
    }

    public void setFailStopActive(boolean active) {
        this.failStopActive.set(active);
    }

    public boolean isReadyForSizeFlush() {
        return getBufferedCount() >= batchFlushSize;
    }

    public int getBufferedCount() {
        return queue.size() + Math.max(0, emergencyBufferedCount.get());
    }

    public long getDroppedTicksCount() {
        return droppedTicksCounter.get();
    }
}