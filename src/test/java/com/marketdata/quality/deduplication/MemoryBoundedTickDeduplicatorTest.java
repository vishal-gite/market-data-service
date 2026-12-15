package com.marketdata.quality.deduplication;

import com.marketdata.common.models.DepthEntry;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.normalization.model.TimestampSource;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MemoryBoundedTickDeduplicatorTest {
    private static final Instant EXCHANGE = Instant.parse("2026-12-15T04:30:00Z");

    @Test
    void doesNotDiscardDepthOrTradeDetailChangesWithinOneExchangeSecond() {
        var deduplicator = new MemoryBoundedTickDeduplicator(1);
        deduplicator.recordAccepted(tick(10, 1, EXCHANGE.plusMillis(100)));
        assertFalse(deduplicator.isDuplicate(tick(11, 1, EXCHANGE.plusMillis(101))));
        assertFalse(deduplicator.isDuplicate(tick(10, 2, EXCHANGE.plusMillis(102))));
        assertTrue(deduplicator.isDuplicate(tick(10, 1, EXCHANGE.plusMillis(125))));
    }

    private NormalizedTick tick(int bidQuantity, int lastQuantity, Instant ingress) {
        var bid = new DepthEntry(bidQuantity, new BigDecimal("99"), 1);
        var depth = new OrderBookDepth(new DepthEntry[] { bid }, new DepthEntry[0]);
        return new NormalizedTick(1, ingress, new BigDecimal("100"), lastQuantity, 1000L,
                new BigDecimal("101"), 500L, 550L, 450L, EXCHANGE, TimestampSource.EXCHANGE_WIRE, depth,
                20, 21, EXCHANGE);
    }
}
