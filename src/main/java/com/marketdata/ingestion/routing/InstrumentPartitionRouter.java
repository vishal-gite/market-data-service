package com.marketdata.ingestion.routing;

import com.marketdata.ingestion.adapter.MarketDataAdapter;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawQuotePacket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Deterministic per-instrument partition router implementing the architecture
 * mandated for same-instrument ordering guarantees:
 *
 * <pre>
 * Packet Decode (single FIFO dispatcher)
 *       |
 *       v
 * Canonical Instrument Identity (instrumentToken)
 *       |
 *       v
 * Deterministic Partition Router (this class)
 *       |
 *  +----+----+----+
 *  |    |    |    |
 * Lane0 Lane1 ... LaneN  (single-consumer, bounded, FIFO)
 * </pre>
 *
 * <p>Routing uses {@code Long.hashCode(instrumentToken) % laneCount}, which is stable
 * for the lifetime of a given instrument token - the same token always maps to the
 * same lane, so packets for a given instrument are always processed in the order they
 * were decoded. Different instruments are very likely routed to different lanes and
 * therefore process concurrently; one slow/backed-up instrument only affects the
 * other instruments that happen to share its lane, not the whole pipeline.</p>
 *
 * <p>Note: the provider instrument token is used here purely as a stable routing
 * key for the lifetime of a connection/session, not as the permanent canonical
 * instrument identity used for persistence or downstream contracts (see mandate
 * Section 4.1 / 7.1 - canonical identity resolution happens further downstream).</p>
 */
public final class InstrumentPartitionRouter {

    private static final Logger log = LoggerFactory.getLogger(InstrumentPartitionRouter.class);

    private final List<InstrumentLane> lanes;
    private final List<Thread> laneThreads = new ArrayList<>();
    private final ExecutorService laneExecutor;
    private final IngestionMetricsRecorder metrics;

    public InstrumentPartitionRouter(
            int laneCount,
            int laneQueueCapacity,
            long laneSubmitTimeoutMillis,
            MarketDataAdapter adapter,
            IngestionMetricsRecorder metrics
    ) {
        if (laneCount < 1) {
            throw new IllegalArgumentException("laneCount must be >= 1");
        }
        this.metrics = metrics;
        this.lanes = new ArrayList<>(laneCount);
        for (int i = 0; i < laneCount; i++) {
            lanes.add(new InstrumentLane(i, laneQueueCapacity, laneSubmitTimeoutMillis, adapter, metrics));
        }
        this.laneExecutor = Executors.newFixedThreadPool(laneCount, r -> {
            Thread t = new Thread(r, "IngestionPipeline-Lane");
            t.setPriority(Thread.MAX_PRIORITY);
            return t;
        });
    }

    public void start() {
        for (InstrumentLane lane : lanes) {
            laneExecutor.submit(lane);
        }
        log.info("Started {} instrument ordering lanes", lanes.size());
    }

    /**
     * Routes a decoded packet to its deterministic lane. Returns {@code true} if
     * accepted. Never blocks indefinitely and never silently drops: a {@code false}
     * return means the lane was saturated even after the configured submit timeout,
     * and the caller must record this as an explicit, observable overload (see
     * {@link IngestionMetricsRecorder#recordLaneSaturationRejection(long)}).
     */
    public boolean route(RawQuotePacket packet) {
        int laneIndex = laneIndexFor(packet.instrumentToken());
        boolean accepted = lanes.get(laneIndex).submit(packet);
        if (!accepted) {
            metrics.recordLaneSaturationRejection(packet.instrumentToken());
            log.error("Lane {} saturated - packet for instrument {} rejected (explicit overload signal, not silently dropped)",
                    laneIndex, packet.instrumentToken());
        }
        return accepted;
    }

    public int laneIndexFor(long instrumentToken) {
        int lane = Long.hashCode(instrumentToken) % lanes.size();
        return lane < 0 ? lane + lanes.size() : lane;
    }

    public int laneCount() {
        return lanes.size();
    }

    /** Stops accepting new lane threads and drains pending work within the given deadline. */
    public void stop(long drainTimeoutMillis) {
        for (InstrumentLane lane : lanes) {
            lane.stop();
        }
        laneExecutor.shutdown();
        try {
            if (!laneExecutor.awaitTermination(drainTimeoutMillis, TimeUnit.MILLISECONDS)) {
                log.warn("Instrument lanes did not drain within {}ms; forcing shutdown. Pending counts: {}",
                        drainTimeoutMillis, pendingCountsForLogging());
                laneExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            laneExecutor.shutdownNow();
        }
    }

    private String pendingCountsForLogging() {
        StringBuilder sb = new StringBuilder();
        for (InstrumentLane lane : lanes) {
            sb.append("lane").append(lane.laneIndex()).append('=').append(lane.pendingCount()).append(' ');
        }
        return sb.toString();
    }
}
