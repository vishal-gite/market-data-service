package com.marketdata.quality.anomaly;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.quality.model.TickSanityState;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests for Service 1 Part 1, Section C: a live reconciliation of all 63 quality DLQ
 * records showed 60 consecutive ABNORMAL_PRICE_SPIKE quarantines for one illiquid option
 * instrument, all comparing against the exact same ~35-minute-stale accepted baseline, because
 * the baseline only advances on acceptance and a quarantined tick never gets a chance to update
 * it. These tests confirm the sustained-move confirmation fix: a genuine, self-consistent new
 * price level is accepted after N agreeing ticks, while an isolated bad print that reverts, or
 * genuinely erratic data, is still rejected and never corrupts the baseline.
 */
class SpikeFilterTest {

    private static final long TOKEN = 16010242L;

    private SpikeFilter filter(int confirmationTicks) {
        return new SpikeFilter(15.0, confirmationTicks);
    }

    private NormalizedTick tickAt(BigDecimal price) {
        Instant now = Instant.parse("2026-11-20T09:17:15Z");
        return NormalizedTick.withoutDepth(
                TOKEN, now, price, null, 100L, null, null, null, null, now, TimestampSource.EXCHANGE_WIRE);
    }

    private TickSanityState acceptedBaseline(BigDecimal price) {
        return TickSanityState.initial(TOKEN)
                .next(price, 100L, 0L, Instant.parse("2026-11-20T08:42:14Z"),
                        Instant.parse("2026-11-20T08:42:14Z"), TimestampSource.EXCHANGE_WIRE);
    }

    @Test
    void normalTickWithinThresholdIsNeverFlagged() {
        SpikeFilter filter = filter(3);
        TickSanityState baseline = acceptedBaseline(new BigDecimal("90.85"));

        assertTrue(filter.detectSpike(tickAt(new BigDecimal("95.00")), baseline).isEmpty());
    }

    @Test
    void isolatedSingleTickSpikeThatRevertsIsAlwaysRejected() {
        SpikeFilter filter = filter(3);
        TickSanityState baseline = acceptedBaseline(new BigDecimal("90.85"));

        // One erratic bad print, then price reverts back near the real baseline next tick.
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("150.00")), baseline).isPresent());
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("91.00")), baseline).isEmpty(),
                "A reverted tick close to the original baseline must pass normally, not be treated as a confirmed move");
    }

    @Test
    void sustainedGenuinePriceMoveIsAcceptedAfterConfirmationStreakAndStopsTheQuarantineDeadlock() {
        SpikeFilter filter = filter(3);
        TickSanityState baseline = acceptedBaseline(new BigDecimal("90.85"));

        // Reproduces the live incident: a stale 35-minute-old baseline (90.85) vs. a genuine new,
        // stable price level around ~107 for a thinly-traded option.
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("107.40")), baseline).isPresent(),
                "1st tick at the new level must still be quarantined (not yet confirmed)");
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("107.00")), baseline).isPresent(),
                "2nd self-consistent tick must still be quarantined (confirmation streak = 2 < 3)");
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("107.45")), baseline).isEmpty(),
                "3rd self-consistent tick must be accepted, breaking the deadlock so the baseline can advance");
    }

    @Test
    void erraticNonAgreeingTicksNeverAccumulateConfirmationAndRemainQuarantinedIndefinitely() {
        SpikeFilter filter = filter(3);
        TickSanityState baseline = acceptedBaseline(new BigDecimal("90.85"));

        // Each tick diverges wildly from the previous rejected tick too - genuinely erratic/bad
        // data, not a stable new level - so confirmation must never be reached even after several
        // consecutive out-of-tolerance prints.
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("150.00")), baseline).isPresent());
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("300.00")), baseline).isPresent());
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("500.00")), baseline).isPresent());
    }

    @Test
    void confirmationStreakResetsOncePriceReturnsWithinBaselineTolerance() {
        SpikeFilter filter = filter(3);
        TickSanityState baseline = acceptedBaseline(new BigDecimal("90.85"));

        assertTrue(filter.detectSpike(tickAt(new BigDecimal("107.40")), baseline).isPresent());
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("107.00")), baseline).isPresent());
        // Price snaps back within tolerance of the real baseline: streak must reset, not
        // silently carry over if the instrument later spikes again.
        assertTrue(filter.detectSpike(tickAt(new BigDecimal("92.00")), baseline).isEmpty());

        assertTrue(filter.detectSpike(tickAt(new BigDecimal("107.50")), baseline).isPresent(),
                "A fresh spike after a reset must start a brand-new confirmation streak, not reuse the old one");
    }
}
