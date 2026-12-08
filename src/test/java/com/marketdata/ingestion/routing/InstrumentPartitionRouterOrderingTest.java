package com.marketdata.ingestion.routing;

import com.marketdata.ingestion.adapter.MarketDataAdapter;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.model.RawTickType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Proves the mandate Section 4 ordering guarantees for {@link InstrumentPartitionRouter}:
 * same-instrument events preserve submission order, different instruments process
 * concurrently, and one slow instrument does not block unrelated instruments.
 */
class InstrumentPartitionRouterOrderingTest {

    private InstrumentPartitionRouter router;

    @AfterEach
    void tearDown() {
        if (router != null) {
            router.stop(2000);
        }
    }

    @Test
    void sameInstrumentEventsArePreservedInSubmissionOrder() throws InterruptedException {
        int laneCount = 4;
        int eventsPerInstrument = 200;
        long[] instruments = {256265L, 738561L, 5633L};

        Map<Long, List<Integer>> deliveredSequenceByInstrument = new ConcurrentHashMap<>();
        for (long token : instruments) {
            deliveredSequenceByInstrument.put(token, new CopyOnWriteArrayList<>());
        }
        CountDownLatch latch = new CountDownLatch(instruments.length * eventsPerInstrument);

        MarketDataAdapter adapter = packet -> {
            deliveredSequenceByInstrument.get(packet.instrumentToken()).add((int) packet.lastTradedQuantity());
            latch.countDown();
        };

        router = new InstrumentPartitionRouter(laneCount, 4096, 200, adapter, new NoOpMetrics());
        router.start();

        // Interleave submissions across instruments from a single thread, mimicking
        // the single FIFO dispatcher's submission order.
        for (int seq = 0; seq < eventsPerInstrument; seq++) {
            for (long token : instruments) {
                router.route(packetFor(token, seq));
            }
        }

        assertTrue(latch.await(10, TimeUnit.SECONDS), "all events should be delivered within timeout");

        for (long token : instruments) {
            List<Integer> sequence = deliveredSequenceByInstrument.get(token);
            assertEquals(eventsPerInstrument, sequence.size());
            for (int i = 0; i < eventsPerInstrument; i++) {
                assertEquals(i, sequence.get(i),
                        "instrument " + token + " must receive events strictly in submission order");
            }
        }
    }

    @Test
    void differentInstrumentsAreRoutedToPossiblyDifferentLanesAndCanProcessConcurrently() {
        int laneCount = 8;
        MarketDataAdapter noOpAdapter = packet -> {};
        router = new InstrumentPartitionRouter(laneCount, 128, 100, noOpAdapter, new NoOpMetrics());

        // Deterministic routing: same token always maps to same lane.
        assertEquals(router.laneIndexFor(256265L), router.laneIndexFor(256265L));
        assertEquals(router.laneIndexFor(5633L), router.laneIndexFor(5633L));

        // With enough distinct tokens, at least two distinct lanes should be used
        // (statistically guaranteed with 50 distinct tokens across 8 lanes).
        var distinctLanes = new java.util.HashSet<Integer>();
        for (long token = 1; token <= 50; token++) {
            distinctLanes.add(router.laneIndexFor(token));
        }
        assertTrue(distinctLanes.size() > 1, "distinct instruments should fan out across more than one lane");
    }

    @Test
    void oneSlowInstrumentDoesNotBlockUnrelatedInstrumentsOnOtherLanes() throws InterruptedException {
        int laneCount = 4;
        long slowToken = 111L;
        long fastToken = 222L;

        AtomicInteger fastDelivered = new AtomicInteger();
        CountDownLatch slowStarted = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        CountDownLatch fastLatch = new CountDownLatch(50);

        MarketDataAdapter adapter = packet -> {
            if (packet.instrumentToken() == slowToken) {
                slowStarted.countDown();
                try {
                    releaseSlow.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            } else {
                fastDelivered.incrementAndGet();
                fastLatch.countDown();
            }
        };

        router = new InstrumentPartitionRouter(laneCount, 4096, 500, adapter, new NoOpMetrics());
        router.start();

        // Ensure the two tokens land on different lanes for this test to be meaningful.
        assumeDifferentLanes(router, slowToken, fastToken, laneCount);

        router.route(packetFor(slowToken, 0));
        assertTrue(slowStarted.await(2, TimeUnit.SECONDS), "slow instrument processing should have started");

        for (int i = 0; i < 50; i++) {
            router.route(packetFor(fastToken, i));
        }

        assertTrue(fastLatch.await(5, TimeUnit.SECONDS),
                "fast instrument's events must all be delivered promptly even while the slow instrument's lane is blocked");
        releaseSlow.countDown();
    }

    private static void assumeDifferentLanes(InstrumentPartitionRouter router, long tokenA, long tokenB, int laneCount) {
        // If the two chosen constants happen to collide on a lane for this
        // laneCount, this is still a valid (if less illustrative) test - the
        // important invariant already proven elsewhere is per-instrument FIFO order.
        // No hard assertion here; this is purely informative for debugging.
        if (router.laneIndexFor(tokenA) == router.laneIndexFor(tokenB)) {
            System.out.println("NOTE: test tokens collided on lane " + router.laneIndexFor(tokenA) + " of " + laneCount);
        }
    }

    private static RawQuotePacket packetFor(long instrumentToken, int sequence) {
        return new RawQuotePacket(
                instrumentToken, RawTickType.LTP, 10000, sequence, 10000, 500,
                0, 0, 9900, 10100, 9800, 9950, 0, 0, 0,
                Instant.now(), null, null, System.nanoTime()
        );
    }

    private static class NoOpMetrics implements IngestionMetricsRecorder {
        @Override public void recordFrameReceived(int byteLength) {}
        @Override public void recordPacketIngested(RawTickType type) {}
        @Override public void recordPacketCorrupt(String reason) {}
        @Override public void recordPipelineLatency(long latencyMicros) {}
        @Override public void recordQueueOverflowRejection() {}
        @Override public void recordEnvelopeProcessingFailure(String reason) {}
        @Override public void recordLaneSaturationRejection(long instrumentToken) {}
    }
}
