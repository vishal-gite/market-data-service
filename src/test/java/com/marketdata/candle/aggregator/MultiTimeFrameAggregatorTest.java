package com.marketdata.candle.aggregator;

import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MultiTimeFrameAggregatorTest {

    private static final long TOKEN = 256265L;

    @Test
    void rollsUpFiveCompleteOneMinuteBarsIntoCompleteFiveMinuteCandle() {
        AtomicReference<CandleBar> published = new AtomicReference<>();
        ApplicationEventPublisher publisher = event -> {
            if (event instanceof CandleBar bar && bar.timeFrame() == TimeFrame.FIVE_MINUTE) {
                published.set(bar);
            }
        };
        MultiTimeFrameAggregator aggregator = new MultiTimeFrameAggregator(new TimeFrameBucketResolver(), publisher, "5m,15m");

        Instant frameStart = Instant.parse("2026-11-11T07:10:00Z");
        BigDecimal[] opens = {
                new BigDecimal("100.00"), new BigDecimal("102.00"), new BigDecimal("98.00"),
                new BigDecimal("101.00"), new BigDecimal("103.00")
        };
        BigDecimal[] closes = {
                new BigDecimal("102.00"), new BigDecimal("98.00"), new BigDecimal("101.00"),
                new BigDecimal("103.00"), new BigDecimal("104.00")
        };
        BigDecimal[] highs = {
                new BigDecimal("103.00"), new BigDecimal("103.00"), new BigDecimal("101.50"),
                new BigDecimal("103.50"), new BigDecimal("105.00")
        };
        BigDecimal[] lows = {
                new BigDecimal("99.00"), new BigDecimal("97.00"), new BigDecimal("97.50"),
                new BigDecimal("100.50"), new BigDecimal("102.50")
        };

        for (int i = 0; i < 5; i++) {
            Instant minuteStart = frameStart.plusSeconds(i * 60L);
            aggregator.onClosedOneMinuteBar(oneMinuteBar(minuteStart, opens[i], highs[i], lows[i], closes[i], 10L + i));
        }

        CandleBar fiveMinBar = published.get();
        assertEquals(opens[0], fiveMinBar.open());
        assertEquals(closes[4], fiveMinBar.close());
        assertEquals(new BigDecimal("105.00"), fiveMinBar.high());
        assertEquals(new BigDecimal("97.00"), fiveMinBar.low());
        assertEquals(10L + 11L + 12L + 13L + 14L, fiveMinBar.volume());
        assertEquals(5, fiveMinBar.tickCount());
        assertFalse(fiveMinBar.isSynthetic(), "all five real constituent 1m bars present -> not synthetic/partial");
    }

    @Test
    void marksFiveMinuteCandleAsSyntheticWhenConstituentOneMinuteBarIsMissing() {
        AtomicReference<CandleBar> published = new AtomicReference<>();
        ApplicationEventPublisher publisher = event -> {
            if (event instanceof CandleBar bar && bar.timeFrame() == TimeFrame.FIVE_MINUTE) {
                published.set(bar);
            }
        };
        MultiTimeFrameAggregator aggregator = new MultiTimeFrameAggregator(new TimeFrameBucketResolver(), publisher, "5m,15m");

        Instant frameStart = Instant.parse("2026-11-11T07:15:00Z");
        // Only 4 of 5 expected 1m bars arrive; minute index 3 is skipped (gap). The 5th
        // bar (index 4) is the boundary-closing minute (bucketEndTime == higherEnd), so
        // it forces finalization of the 5m rollup even though a constituent is missing.
        int[] minuteIndices = {0, 1, 2, 4};
        for (int i : minuteIndices) {
            Instant minuteStart = frameStart.plusSeconds(i * 60L);
            aggregator.onClosedOneMinuteBar(oneMinuteBar(minuteStart,
                    new BigDecimal("100.00"), new BigDecimal("100.00"),
                    new BigDecimal("100.00"), new BigDecimal("100.00"), 1L));
        }

        CandleBar fiveMinBar = published.get();
        assertTrue(fiveMinBar.isSynthetic(), "missing a constituent 1m bar must mark the rollup as partial/synthetic");
    }

    @Test
    void liveRollupTimeFramesAreConfigurableNotHardcoded() {
        // Task 2.10: the set of live-rolled-up higher timeframes must be driven by configuration,
        // not a fixed pair of hardcoded calls. Configuring only "3m" must roll up 3m and must NOT
        // produce a 5m/15m candle.
        AtomicReference<CandleBar> threeMinBar = new AtomicReference<>();
        AtomicReference<CandleBar> fiveMinBar = new AtomicReference<>();
        ApplicationEventPublisher publisher = event -> {
            if (event instanceof CandleBar bar) {
                if (bar.timeFrame() == TimeFrame.THREE_MINUTE) threeMinBar.set(bar);
                if (bar.timeFrame() == TimeFrame.FIVE_MINUTE) fiveMinBar.set(bar);
            }
        };
        MultiTimeFrameAggregator aggregator = new MultiTimeFrameAggregator(new TimeFrameBucketResolver(), publisher, "3m");

        Instant frameStart = Instant.parse("2026-11-11T07:09:00Z");
        for (int i = 0; i < 3; i++) {
            Instant minuteStart = frameStart.plusSeconds(i * 60L);
            aggregator.onClosedOneMinuteBar(oneMinuteBar(minuteStart,
                    new BigDecimal("100.00"), new BigDecimal("100.00"),
                    new BigDecimal("100.00"), new BigDecimal("100.00"), 1L));
        }

        assertTrue(threeMinBar.get() != null, "configured 3m timeframe must be rolled up");
        assertEquals(null, fiveMinBar.get(), "unconfigured 5m timeframe must not be rolled up");
    }

    private CandleBar oneMinuteBar(Instant start, BigDecimal open, BigDecimal high, BigDecimal low,
                                    BigDecimal close, long volume) {
        return new CandleBar(
                TOKEN, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE,
                open, high, low, close, volume, null, 1, true, false, Instant.now()
        );
    }
}
