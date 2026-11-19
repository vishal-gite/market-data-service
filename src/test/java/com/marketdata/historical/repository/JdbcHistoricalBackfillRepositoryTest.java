package com.marketdata.historical.repository;

import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalInterval;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class JdbcHistoricalBackfillRepositoryTest {

    @Test
    void historicalUpsertIsIdempotentAndDoesNotReplaceValidLiveCandles() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        JdbcHistoricalBackfillRepository repository = new JdbcHistoricalBackfillRepository(jdbc);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");
        HistoricalCandleRecord candle = new HistoricalCandleRecord(
                123L, bucket, bucket.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN, 500L, null
        );

        repository.batchUpsertHistoricalCandles(List.of(candle));

        var sql = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(jdbc).batchUpdate(sql.capture(), any(MapSqlParameterSource[].class));
        assertTrue(sql.getValue().contains("ON CONFLICT (bucket, instrument_token, timeframe)"));
        assertTrue(sql.getValue().contains("data_source = 'HISTORICAL'"));
        assertTrue(sql.getValue().contains("source_provider = EXCLUDED.source_provider"));
        assertTrue(sql.getValue().contains("high_price = EXCLUDED.high_price"));
        assertTrue(sql.getValue().contains("low_price = EXCLUDED.low_price"));
        assertTrue(sql.getValue().contains("data_source <> 'LIVE'"));
        assertTrue(sql.getValue().contains("is_synthetic = TRUE"));
    }

    @Test
    void cancelJobOnlyTransitionsNonTerminalJobsAndReturnsWhetherItDidSo() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        JdbcHistoricalBackfillRepository repository = new JdbcHistoricalBackfillRepository(jdbc);
        java.util.UUID jobId = java.util.UUID.randomUUID();

        when(jdbc.update(anyString(), any(MapSqlParameterSource.class))).thenReturn(1);
        assertTrue(repository.cancelJob(jobId));

        var sql = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(jdbc).update(sql.capture(), any(MapSqlParameterSource.class));
        assertTrue(sql.getValue().contains("state = 'CANCELLED'"));
        assertTrue(sql.getValue().contains("state NOT IN ('COMPLETED', 'CANCELLED')"));

        reset(jdbc);
        when(jdbc.update(anyString(), any(MapSqlParameterSource.class))).thenReturn(0);
        assertTrue(!repository.cancelJob(jobId));
    }
}
