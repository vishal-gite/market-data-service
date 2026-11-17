package com.marketdata.persistence.batch;

import com.marketdata.persistence.entity.TickEntity;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TickBatchBufferTest {

    @Test
    void preservesQueueOverflowInEmergencyBufferAndDrainsEveryTick() {
        TickBatchBuffer buffer = new TickBatchBuffer(2, 1);
        List<TickEntity> ticks = List.of(tick(1), tick(2), tick(3));

        assertEquals(3, buffer.requeueBatch(ticks));
        assertTrue(buffer.isFailStopActive());
        assertEquals(3, buffer.getBufferedCount());

        List<TickEntity> firstBatch = buffer.drainBatch();
        List<TickEntity> remaining = buffer.drainBatch();

        assertEquals(2, firstBatch.size());
        assertEquals(1, remaining.size());
        Set<Long> tokens = java.util.stream.Stream.concat(firstBatch.stream(), remaining.stream())
                .map(TickEntity::instrumentToken)
                .collect(Collectors.toSet());
        assertEquals(Set.of(1L, 2L, 3L), tokens);
        assertFalse(buffer.isFailStopActive());
    }

    private static TickEntity tick(long token) {
        Instant timestamp = Instant.parse("2026-11-08T10:00:00Z").plusSeconds(token);
        return new TickEntity(
                timestamp, token, BigDecimal.valueOf(token), 1, 1L,
                BigDecimal.valueOf(token), null, null, null, null
        );
    }
}
