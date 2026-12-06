package com.marketdata.candle.aggregator;

import com.marketdata.candle.builder.RollingCandleBuffer;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.LateTickHandler;
import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.MutableCandleBucket;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

class InMemoryCandleAggregatorTest {

    @Test
    void lateArrivingTickUpdatesStillOpenPreviousMinuteBucket() {
        Instant bucketStart = Instant.parse("2026-11-11T07:09:00Z");
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:10:02Z"), ZoneOffset.UTC);
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        MutableCandleBucket previousMinute = buffer.getOrCreateBucket(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE);
        previousMinute.updateWithTick(new BigDecimal("22000.00"), 100L, 15L);
        LateTickHandler lateTickHandler = mock(LateTickHandler.class);
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                lateTickHandler,
                mock(ApplicationEventPublisher.class),
                clock
        );

        aggregator.processTick(tick(bucketStart.plusSeconds(59), 110L));

        assertEquals(2, previousMinute.getTickCount());
        assertEquals(110L, previousMinute.getLastDayVolume());
        verifyNoInteractions(lateTickHandler);
    }

    @Test
    void computesOpenHighLowCloseFromKnownTickSequence() {
        Instant bucketStart = Instant.parse("2026-11-11T07:09:00Z");
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:09:30Z"), ZoneOffset.UTC);
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        LateTickHandler lateTickHandler = mock(LateTickHandler.class);
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                lateTickHandler,
                mock(ApplicationEventPublisher.class),
                clock
        );

        // Known sequence: open=100, then 105 (new high), then 95 (new low), then 102 (close)
        aggregator.processTick(tick(bucketStart.plusSeconds(1), new BigDecimal("100.00"), 10L));
        aggregator.processTick(tick(bucketStart.plusSeconds(10), new BigDecimal("105.00"), 15L));
        aggregator.processTick(tick(bucketStart.plusSeconds(20), new BigDecimal("95.00"), 25L));
        aggregator.processTick(tick(bucketStart.plusSeconds(25), new BigDecimal("102.00"), 40L));

        MutableCandleBucket bucket = buffer.getBucket(
                new CandleKey(501, bucketStart, TimeFrame.ONE_MINUTE)).orElseThrow();
        var bar = bucket.toImmutable(false);

        assertEquals(new BigDecimal("100.00"), bar.open());
        assertEquals(new BigDecimal("105.00"), bar.high());
        assertEquals(new BigDecimal("95.00"), bar.low());
        assertEquals(new BigDecimal("102.00"), bar.close());
        // Volume is accumulated as the delta between successive cumulative-day-volume
        // readings; the first tick (10) seeds the baseline and contributes no delta,
        // so bar volume = (15-10) + (25-15) + (40-25) = 30.
        assertEquals(30L, bar.volume());
        assertEquals(4, bar.tickCount());
        verifyNoInteractions(lateTickHandler);
    }

    /**
     * Regression test (Service 1 Part 1, Section B): confirms a true market-silence gap
     * (zero ticks for an entire minute, e.g. during a dead-socket outage) produces NO candle
     * row at all for that bucket - it must never be fabricated with a carried-forward price and
     * tickCount=1. A live anomaly previously observed (tick_count=1, is_synthetic=false flat
     * candles minted every minute throughout an outage with zero underlying raw ticks) was
     * traced to a stale deployed artifact predating this behaviour, not to current source: since
     * InMemoryCandleAggregator.processTick() is the sole path that creates/updates a bucket and it
     * is only invoked from real decoded ticks, finalizeClosedBuckets() can only emit a bar for a
     * bucket that was actually created by a genuine tick.
     */
    @Test
    void finalizeClosedBucketsEmitsNoCandleForAMinuteWithNoTicksAtAll() {
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:11:01Z"), ZoneOffset.UTC);
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                mock(LateTickHandler.class),
                mock(ApplicationEventPublisher.class),
                clock
        );

        // No processTick() call at all for the 07:09-07:10 or 07:10-07:11 buckets: simulates
        // a full minute (or more) of total silence, e.g. a dead WebSocket with zero frames.
        var finalized = aggregator.finalizeClosedBuckets(
                Instant.parse("2026-11-11T07:11:00Z"), TimeFrame.ONE_MINUTE);

        assertEquals(0, finalized.size(),
                "A genuinely silent minute must result in an absent row (a detectable gap), " +
                        "never a fabricated flat/carried-forward candle");
    }

    /**
     * Regression test: a bucket closed from exactly one genuine tick (e.g. a sparse index quote
     * that legitimately updates only once in a minute) must be reported as NOT synthetic and with
     * tickCount=1 - this is real, if sparse, data and must not be conflated with the fabricated
     * phantom-tick scenario above.
     */
    @Test
    void sparseSingleRealTickBucketIsNotFlaggedSynthetic() {
        Instant bucketStart = Instant.parse("2026-11-11T07:09:00Z");
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:09:30Z"), ZoneOffset.UTC);
        RollingCandleBuffer buffer = new RollingCandleBuffer();
        InMemoryCandleAggregator aggregator = new InMemoryCandleAggregator(
                new TimeFrameBucketResolver(),
                buffer,
                mock(CandleIntegrityValidator.class),
                mock(LateTickHandler.class),
                mock(ApplicationEventPublisher.class),
                clock
        );

        aggregator.processTick(tick(bucketStart.plusSeconds(5), new BigDecimal("25800.60"), 0L));

        var bar = buffer.getBucket(new CandleKey(501, bucketStart, TimeFrame.ONE_MINUTE))
                .orElseThrow()
                .toImmutable(true);

        assertEquals(1, bar.tickCount());
        org.junit.jupiter.api.Assertions.assertFalse(bar.isSynthetic(),
                "A single genuine tick must not be marked synthetic even though volume/price are flat");
    }

    private NormalizedTick tick(Instant timestamp, Long volume) {
        return NormalizedTick.withoutDepth(
                501,
                timestamp,
                new BigDecimal("22000.10"),
                null,
                volume,
                null,
                null,
                null,
                null,
                timestamp,
                TimestampSource.EXCHANGE_WIRE
        );
    }

    private NormalizedTick tick(Instant timestamp, BigDecimal price, Long cumulativeVolume) {
        return NormalizedTick.withoutDepth(
                501,
                timestamp,
                price,
                null,
                cumulativeVolume,
                null,
                null,
                null,
                null,
                timestamp,
                TimestampSource.EXCHANGE_WIRE
        );
    }
}
