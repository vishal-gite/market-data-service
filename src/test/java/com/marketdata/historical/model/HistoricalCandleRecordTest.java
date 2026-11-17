package com.marketdata.historical.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertThrows;

class HistoricalCandleRecordTest {

    @Test
    void rejectsInvalidOhlcAndNegativeQuantities() {
        Instant start = Instant.parse("2024-01-01T09:15:00Z");

        assertThrows(IllegalArgumentException.class, () -> new HistoricalCandleRecord(
                123L, start, start.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.TEN, BigDecimal.valueOf(9), BigDecimal.valueOf(8),
                BigDecimal.valueOf(9), 1L, null
        ));
        assertThrows(IllegalArgumentException.class, () -> new HistoricalCandleRecord(
                123L, start, start.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.ONE, BigDecimal.ONE, BigDecimal.ONE, -1L, 0L
        ));
    }
}
