package com.marketdata.ingestion.routing;

import com.marketdata.ingestion.adapter.MarketDataAdapter;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawQuotePacket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A single-consumer, bounded, strictly-FIFO processing lane for one shard of the
 * instrument key space.
 *
 * <p>Every {@link RawQuotePacket} for a given instrument token is always routed to
 * exactly one lane (see {@link InstrumentPartitionRouter}), and this lane drains its
 * queue on a single dedicated thread. This guarantees that packets for the same
 * instrument are delivered to {@link MarketDataAdapter#routeRawPacket(RawQuotePacket)}
 * in the same order they were decoded, even though many lanes run concurrently for
 * different instruments.</p>
 */
public final class InstrumentLane implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(InstrumentLane.class);

    private final int laneIndex;
    private final BlockingQueue<RawQuotePacket> queue;
    private final MarketDataAdapter adapter;
    private final IngestionMetricsRecorder metrics;
    private final long submitTimeoutMillis;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public InstrumentLane(
            int laneIndex,
            int queueCapacity,
            long submitTimeoutMillis,
            MarketDataAdapter adapter,
            IngestionMetricsRecorder metrics
    ) {
        this.laneIndex = laneIndex;
        this.queue = new LinkedBlockingQueue<>(queueCapacity);
        this.submitTimeoutMillis = submitTimeoutMillis;
        this.adapter = adapter;
        this.metrics = metrics;
    }

    /**
     * Attempts to submit a decoded packet to this lane, waiting up to the configured
     * submit timeout if the lane is temporarily saturated. Never blocks indefinitely.
     *
     * @return {@code true} if accepted, {@code false} if the lane was saturated even
     *         after waiting the submit timeout (caller must treat this as an explicit,
     *         observable overload - never a silent drop).
     */
    public boolean submit(RawQuotePacket packet) {
        try {
            return queue.offer(packet, submitTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    public int pendingCount() {
        return queue.size();
    }

    public int laneIndex() {
        return laneIndex;
    }

    @Override
    public void run() {
        log.info("Instrument lane {} started on thread {}", laneIndex, Thread.currentThread().getName());
        while (running.get() || !queue.isEmpty()) {
            try {
                RawQuotePacket packet = queue.poll(200, TimeUnit.MILLISECONDS);
                if (packet == null) {
                    continue;
                }
                try {
                    metrics.recordPacketIngested(packet.tickType());
                    adapter.routeRawPacket(packet);
                } catch (Exception e) {
                    // One bad packet in a lane must not stop the lane from processing
                    // the remaining, independent packets behind it.
                    log.error("Lane {} failed to route packet for instrument {}", laneIndex, packet.instrumentToken(), e);
                    metrics.recordEnvelopeProcessingFailure("lane_route_failure");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Instrument lane {} interrupted", laneIndex);
                break;
            }
        }
        log.info("Instrument lane {} drained and exited ({} packets remaining at exit)", laneIndex, queue.size());
    }

    /** Signals the lane to stop accepting new work once drained; does not discard pending packets. */
    public void stop() {
        running.set(false);
    }
}
