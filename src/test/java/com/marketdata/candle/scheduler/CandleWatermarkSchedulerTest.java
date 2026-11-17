package com.marketdata.candle.scheduler;

import com.marketdata.candle.aggregator.CandleAggregator;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.recovery.checkpoint.CheckpointManager;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Failure-injection tests for G3: the candle-bucket checkpoint must only advance once the
 * finalized candle bar is durably persisted, mirroring the tick-persistence durability guarantee.
 * Finalized bars are evicted from the in-memory candle buffer by finalizeClosedBuckets() before
 * persistence is attempted, so a persistence failure here is unrecoverable for that bar UNLESS the
 * checkpoint correctly stays behind, allowing startup gap recovery to re-derive it from durably
 * persisted raw ticks.
 */
class CandleWatermarkSchedulerTest {

    @Test
    void advancesCandleCheckpointOnlyAfterSuccessfulPersistence() {
        CandleAggregator aggregator = mock(CandleAggregator.class);
        CandleRepository repository = mock(CandleRepository.class);
        TimeFrameBucketResolver bucketResolver = mock(TimeFrameBucketResolver.class);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        Clock clock = Clock.fixed(Instant.parse("2026-11-16T10:01:01Z"), ZoneOffset.UTC);

        Instant floor = Instant.parse("2026-11-16T10:01:00Z");
        when(bucketResolver.resolveFloorBucket(clock.instant(), TimeFrame.ONE_MINUTE)).thenReturn(floor);
        CandleBar bar = candle(501, floor.minusSeconds(60));
        when(aggregator.finalizeClosedBuckets(floor, TimeFrame.ONE_MINUTE)).thenReturn(List.of(bar));

        CandleWatermarkScheduler scheduler = new CandleWatermarkScheduler(
                aggregator, repository, bucketResolver, checkpointManager, clock
        );

        scheduler.runOneMinuteWatermarkSweep();

        verify(repository).upsertBatch(List.of(bar));
        verify(checkpointManager).recordCandleProgress(bar);
    }

    @Test
    void doesNotAdvanceCandleCheckpointWhenPersistenceFails() {
        CandleAggregator aggregator = mock(CandleAggregator.class);
        CandleRepository repository = mock(CandleRepository.class);
        TimeFrameBucketResolver bucketResolver = mock(TimeFrameBucketResolver.class);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        Clock clock = Clock.fixed(Instant.parse("2026-11-16T10:01:01Z"), ZoneOffset.UTC);

        Instant floor = Instant.parse("2026-11-16T10:01:00Z");
        when(bucketResolver.resolveFloorBucket(clock.instant(), TimeFrame.ONE_MINUTE)).thenReturn(floor);
        CandleBar bar = candle(502, floor.minusSeconds(60));
        when(aggregator.finalizeClosedBuckets(floor, TimeFrame.ONE_MINUTE)).thenReturn(List.of(bar));
        doThrow(new RuntimeException("simulated DB outage")).when(repository).upsertBatch(anyCollection());

        CandleWatermarkScheduler scheduler = new CandleWatermarkScheduler(
                aggregator, repository, bucketResolver, checkpointManager, clock
        );

        // The bar is already evicted from the in-memory buffer at this point (by finalizeClosedBuckets),
        // so a persistence failure here means the candle itself is lost; what must NOT happen is the
        // checkpoint silently advancing past it as if it were safely durable.
        assertThrows(RuntimeException.class, scheduler::runOneMinuteWatermarkSweep);

        verify(checkpointManager, never()).recordCandleProgress(bar);
    }

    private static CandleBar candle(long token, Instant bucketStart) {
        return new CandleBar(token, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                100L, 15L, 1, true, false, bucketStart.plusSeconds(60));
    }
}
