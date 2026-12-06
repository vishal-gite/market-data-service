package com.marketdata.recovery.reconciliation;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * E1: verifies the reconciliation job correctly reads the existing cross-stage Micrometer
 * counters and computes the documented gap formulas, without requiring a live Kafka/Redis/
 * TimescaleDB -- it only depends on the MeterRegistry contract.
 */
class PipelineConsistencyReconciliationServiceTest {

    @Test
    void reportsNoSignificantGapWhenEveryQualityPassedTickIsFullyAccountedFor() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Counter.builder("marketdata.quality.ticks.passed").register(registry).increment(1000);
        Counter.builder("marketdata.publishing.events.success").tag("event_type", "tick").register(registry).increment(950);
        Counter.builder("marketdata.publishing.events.failed").tag("event_type", "tick").register(registry).increment(30);
        Counter.builder("marketdata.publishing.events.dropped").register(registry).increment(20);
        Counter.builder("marketdata.persistence.listener.events.total").register(registry).increment(1000);
        Counter.builder("marketdata.persistence.db.inserted.total").register(registry).increment(1000);

        PipelineConsistencyReconciliationService service =
                new PipelineConsistencyReconciliationService(registry, 0.01);

        PipelineConsistencySnapshot snapshot = service.computeSnapshot();

        assertEquals(0.0, snapshot.unexplainedPublishGap(), 0.0001);
        assertEquals(0.0, snapshot.unexplainedDbGap(), 0.0001);
        assertFalse(snapshot.hasSignificantUnexplainedGap(0.01));
    }

    @Test
    void toleratesRoutineInFlightAsyncBufferingLagBetweenListenerAndDbInsert() {
        // A small number of ticks are still sitting in TickBatchBuffer, not yet flushed --
        // this must NOT be flagged as a bug at a 1% tolerance for a 10,000-tick volume.
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Counter.builder("marketdata.quality.ticks.passed").register(registry).increment(10_000);
        Counter.builder("marketdata.publishing.events.success").tag("event_type", "tick").register(registry).increment(10_000);
        Counter.builder("marketdata.persistence.listener.events.total").register(registry).increment(10_000);
        Counter.builder("marketdata.persistence.db.inserted.total").register(registry).increment(9_950);

        PipelineConsistencyReconciliationService service =
                new PipelineConsistencyReconciliationService(registry, 0.01);

        PipelineConsistencySnapshot snapshot = service.computeSnapshot();

        assertEquals(50.0, snapshot.unexplainedDbGap(), 0.0001);
        assertFalse(snapshot.hasSignificantUnexplainedGap(0.01));
    }

    @Test
    void flagsAGenuinelyUnexplainedGapThatExceedsTolerance() {
        // 500 of 10,000 quality-passed ticks (5%) vanished: not published, not failed, not
        // dropped -- a real, alertable gap, not routine buffering noise.
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Counter.builder("marketdata.quality.ticks.passed").register(registry).increment(10_000);
        Counter.builder("marketdata.publishing.events.success").tag("event_type", "tick").register(registry).increment(9_500);
        Counter.builder("marketdata.persistence.listener.events.total").register(registry).increment(9_500);
        Counter.builder("marketdata.persistence.db.inserted.total").register(registry).increment(9_500);

        PipelineConsistencyReconciliationService service =
                new PipelineConsistencyReconciliationService(registry, 0.01);

        PipelineConsistencySnapshot snapshot = service.computeSnapshot();

        assertEquals(500.0, snapshot.unexplainedPublishGap(), 0.0001);
        assertTrue(snapshot.hasSignificantUnexplainedGap(0.01));
    }

    @Test
    void candleAndCorrectionPublishingNeverCreateAFalseTickPublishingGap() {
        // Finding #3 regression test: every quality-passed tick is correctly published, but the
        // shared marketdata.publishing.events.success counter also receives a much larger number
        // of candle and candle-correction increments (as happens every minute in production,
        // once per closed candle per instrument/timeframe plus any late corrections). Before the
        // fix this manufactured an ever-growing negative "unexplainedPublishGap" even though no
        // tick was ever lost.
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Counter.builder("marketdata.quality.ticks.passed").register(registry).increment(1_000);
        Counter.builder("marketdata.publishing.events.success").tag("event_type", "tick").register(registry).increment(1_000);
        Counter.builder("marketdata.publishing.events.success").tag("event_type", "candle").register(registry).increment(5_000);
        Counter.builder("marketdata.publishing.events.success").tag("event_type", "candle_correction").register(registry).increment(750);
        Counter.builder("marketdata.publishing.events.failed").tag("event_type", "candle").register(registry).increment(40);
        Counter.builder("marketdata.persistence.listener.events.total").register(registry).increment(1_000);
        Counter.builder("marketdata.persistence.db.inserted.total").register(registry).increment(1_000);

        PipelineConsistencyReconciliationService service =
                new PipelineConsistencyReconciliationService(registry, 0.01);

        PipelineConsistencySnapshot snapshot = service.computeSnapshot();

        assertEquals(1_000.0, snapshot.publishSuccess(), 0.0001);
        assertEquals(0.0, snapshot.publishFailed(), 0.0001);
        assertEquals(0.0, snapshot.unexplainedPublishGap(), 0.0001);
        assertFalse(snapshot.hasSignificantUnexplainedGap(0.01));
    }

    @Test
    void exposesTheLastComputedSnapshotAfterAScheduledRun() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PipelineConsistencyReconciliationService service =
                new PipelineConsistencyReconciliationService(registry, 0.01);

        assertNull(service.getLastSnapshot());
        service.reconcilePipelineCounts();

        assertNotNull(service.getLastSnapshot());
    }
}
