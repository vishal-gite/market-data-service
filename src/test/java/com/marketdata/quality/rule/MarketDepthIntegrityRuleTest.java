package com.marketdata.quality.rule;

import com.marketdata.common.models.DepthEntry;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.quality.model.QualityViolationType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** R13: genuine bid/ask crossed-or-locked order book check. */
class MarketDepthIntegrityRuleTest {

    private static final Instant NOW = Instant.parse("2026-11-12T04:00:00Z");
    private final MarketDepthIntegrityRule rule = new MarketDepthIntegrityRule();

    @Test
    void acceptsNormalBookWhereBidIsBelowAsk() {
        NormalizedTick tick = tick(depth(bidAsk(99, 10), bidAsk(100, 10)));
        assertTrue(rule.evaluate(tick, null).isEmpty());
    }

    @Test
    void rejectsCrossedBookWhereBidExceedsAsk() {
        NormalizedTick tick = tick(depth(bidAsk(101, 10), bidAsk(100, 10)));
        Optional<com.marketdata.quality.model.QualityViolationRecord> violation = rule.evaluate(tick, null);
        assertTrue(violation.isPresent());
        assertEquals(QualityViolationType.CROSSED_OR_LOCKED_ORDER_BOOK, violation.get().violationType());
    }

    @Test
    void rejectsLockedBookWhereBidEqualsAsk() {
        NormalizedTick tick = tick(depth(bidAsk(100, 10), bidAsk(100, 10)));
        Optional<com.marketdata.quality.model.QualityViolationRecord> violation = rule.evaluate(tick, null);
        assertTrue(violation.isPresent());
        assertEquals(QualityViolationType.CROSSED_OR_LOCKED_ORDER_BOOK, violation.get().violationType());
    }

    @Test
    void ignoresEmptyOrAbsentDepth() {
        assertTrue(rule.evaluate(tick(null), null).isEmpty());
        assertTrue(rule.evaluate(tick(OrderBookDepth.empty()), null).isEmpty());
    }

    @Test
    void ignoresSideWithZeroQuantityLevels() {
        // Best bid level has zero quantity (unavailable); should not be treated as a real crossed book.
        NormalizedTick tick = tick(depth(new DepthEntry[]{DepthEntry.EMPTY}, bidAsk(50, 10)));
        assertTrue(rule.evaluate(tick, null).isEmpty());
    }

    private static DepthEntry[] bidAsk(double price, int quantity) {
        return new DepthEntry[]{new DepthEntry(quantity, BigDecimal.valueOf(price), 1)};
    }

    private static OrderBookDepth depth(DepthEntry[] bids, DepthEntry[] asks) {
        return new OrderBookDepth(bids, asks);
    }

    private static NormalizedTick tick(OrderBookDepth depth) {
        return new NormalizedTick(501, NOW, BigDecimal.TEN, null, 100L, null,
                null, null, null, NOW, TimestampSource.EXCHANGE_WIRE, depth);
    }
}
