package com.marketdata.quality.rule;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.TickSanityState;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** R13: explicit negative Open Interest rejection, in addition to the pre-existing OI-collapse check. */
class OpenInterestSanityRuleTest {

    private static final Instant NOW = Instant.parse("2026-11-12T04:00:00Z");
    private final OpenInterestSanityRule rule = new OpenInterestSanityRule();

    @Test
    void rejectsNegativeOpenInterestWithNoPriorState() {
        NormalizedTick tick = tick(-1L);
        Optional<QualityViolationRecord> violation = rule.evaluate(tick, null);
        assertTrue(violation.isPresent());
        assertEquals(QualityViolationType.NEGATIVE_OPEN_INTEREST, violation.get().violationType());
    }

    @Test
    void rejectsNegativeOpenInterestEvenWithPriorState() {
        TickSanityState previous = TickSanityState.initial(501)
                .next(BigDecimal.TEN, 100L, 500L, NOW, NOW, TimestampSource.EXCHANGE_WIRE);
        Optional<QualityViolationRecord> violation = rule.evaluate(tick(-5L), previous);
        assertTrue(violation.isPresent());
        assertEquals(QualityViolationType.NEGATIVE_OPEN_INTEREST, violation.get().violationType());
    }

    @Test
    void acceptsZeroAndPositiveOpenInterest() {
        assertTrue(rule.evaluate(tick(0L), null).isEmpty());
        assertTrue(rule.evaluate(tick(100L), null).isEmpty());
    }

    @Test
    void stillDetectsAnomalousOiCollapseWhenNonNegative() {
        TickSanityState previous = TickSanityState.initial(501)
                .next(BigDecimal.TEN, 100L, 200000L, NOW, NOW, TimestampSource.EXCHANGE_WIRE);
        Optional<QualityViolationRecord> violation = rule.evaluate(tick(0L), previous);
        assertTrue(violation.isPresent());
        assertEquals(QualityViolationType.ANOMALOUS_OI_COLLAPSE, violation.get().violationType());
    }

    private static NormalizedTick tick(Long openInterest) {
        return NormalizedTick.withoutDepth(501, NOW, BigDecimal.TEN, null, 100L, null,
                openInterest, null, null, NOW, TimestampSource.EXCHANGE_WIRE);
    }
}
