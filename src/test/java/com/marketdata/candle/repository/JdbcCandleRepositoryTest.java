package com.marketdata.candle.repository;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * R6 remediation tests: {@code market_candles_1m} now carries a
 * {@code canonical_instrument_id} column (previously absent -- Pre-Phase-3 audit
 * finding R6), resolved from the same in-memory {@link CanonicalInstrumentIdResolver}
 * cache already used for tick persistence and Kafka partitioning.
 */
class JdbcCandleRepositoryTest {

    private static CandleBar candle(long token, Instant bucket) {
        return new CandleBar(token, bucket, bucket.plusSeconds(60), TimeFrame.ONE_MINUTE,
                BigDecimal.ONE, BigDecimal.TEN, BigDecimal.ONE, BigDecimal.TEN,
                100L, 5L, 10, true, false, Instant.now());
    }

    @Test
    void upsertBatchResolvesCanonicalIdFromTheKiteInMemoryCacheAndIncludesItInTheSql() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        UUID canonicalId = UUID.randomUUID();
        when(resolver.resolve(ProviderName.KITE, 256265L)).thenReturn(Optional.of(canonicalId.toString()));
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider());
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(256265L, bucket)));

        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<MapSqlParameterSource[]> batchCaptor = ArgumentCaptor.forClass(MapSqlParameterSource[].class);
        verify(jdbc).batchUpdate(sqlCaptor.capture(), batchCaptor.capture());
        assertTrue(sqlCaptor.getValue().contains("canonical_instrument_id"));
        assertTrue(sqlCaptor.getValue().contains(
                "COALESCE(EXCLUDED.canonical_instrument_id, market_candles_1m.canonical_instrument_id)"));
        assertEquals(canonicalId, batchCaptor.getValue()[0].getValue("canonicalId"));
    }

    @Test
    void upsertBatchLeavesCanonicalIdNullOnACacheMissRatherThanFabricatingIdentity() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider());
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(999999L, bucket)));

        ArgumentCaptor<MapSqlParameterSource[]> batchCaptor = ArgumentCaptor.forClass(MapSqlParameterSource[].class);
        verify(jdbc).batchUpdate(anyString(), batchCaptor.capture());
        assertNull(batchCaptor.getValue()[0].getValue("canonicalId"));
    }

    @Test
    void applyCorrectionReturnsIncrementedSequenceFromUpdateReturning() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider());
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");
        CandleBar corrected = candle(256265L, bucket);

        when(jdbc.query(
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.any(MapSqlParameterSource.class),
                org.mockito.ArgumentMatchers.<org.springframework.jdbc.core.RowMapper<Integer>>any()
        )).thenReturn(List.of(2));

        int sequence = repository.applyCorrection(corrected);

        assertEquals(2, sequence);
        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        verify(jdbc).query(sqlCaptor.capture(), org.mockito.ArgumentMatchers.any(MapSqlParameterSource.class),
                org.mockito.ArgumentMatchers.<org.springframework.jdbc.core.RowMapper<Integer>>any());
        assertTrue(sqlCaptor.getValue().contains("correction_sequence = market_candles_1m.correction_sequence + 1"));
        assertTrue(sqlCaptor.getValue().contains("RETURNING correction_sequence"));
    }

    @Test
    void applyCorrectionThrowsWhenNoMatchingRowExists() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider());
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        when(jdbc.query(
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.any(MapSqlParameterSource.class),
                org.mockito.ArgumentMatchers.<org.springframework.jdbc.core.RowMapper<Integer>>any()
        )).thenReturn(List.of());

        org.junit.jupiter.api.function.Executable attempt = () -> repository.applyCorrection(candle(256265L, bucket));

        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, attempt);
    }
}
