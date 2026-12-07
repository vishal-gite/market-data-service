package com.marketdata.candle.repository;

import com.marketdata.candle.metrics.CandleMetricsRecorder;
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
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class));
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
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class));
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(999999L, bucket)));

        ArgumentCaptor<MapSqlParameterSource[]> batchCaptor = ArgumentCaptor.forClass(MapSqlParameterSource[].class);
        verify(jdbc).batchUpdate(anyString(), batchCaptor.capture());
        assertNull(batchCaptor.getValue()[0].getValue("canonicalId"));
    }

    @Test
    void upsertBatchGuardsAgainstCrossProviderTokenCollisionAndSignalsTheConflict() {
        // Part 1 / Task 1.1 regression: a 0-row batchUpdate result means the ON CONFLICT ...
        // WHERE guard rejected the write (the existing row belongs to a different canonically
        // resolved instrument), not an ordinary insert. The repository must never swallow this
        // silently; it must surface it via CandleMetricsRecorder.
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        when(resolver.resolve(ProviderName.KITE, 256265L)).thenReturn(Optional.of(UUID.randomUUID().toString()));
        when(jdbc.batchUpdate(anyString(), org.mockito.ArgumentMatchers.<MapSqlParameterSource[]>any()))
                .thenReturn(new int[]{0});
        CandleMetricsRecorder metrics = mock(CandleMetricsRecorder.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                metrics);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(256265L, bucket)));

        verify(metrics).recordCrossProviderIdentityConflict("live");
    }

    @Test
    void upsertBatchRejectsSameProviderWriteWhenResolvedCanonicalIdsDisagree() {
        // User-flagged gap fix: a LIVE row already persisted for instrument_token=256265 must
        // not be silently overwritten by another LIVE candidate for the SAME provider/token
        // whose resolved canonical identity actively disagrees (expired-contract token reuse,
        // or an unreconciled canonical mapping correction). "existing row is LIVE" alone must
        // never be treated as sufficient proof of same-instrument identity -- the SQL guard
        // itself (exercised against a real Postgres instance) is what actually rejects this;
        // here we assert the guard SQL encodes the disagreement check, and that a 0-row result
        // is still correctly classified as a conflict (not silently accepted).
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        when(resolver.resolve(ProviderName.KITE, 256265L)).thenReturn(Optional.of(UUID.randomUUID().toString()));
        when(jdbc.batchUpdate(anyString(), org.mockito.ArgumentMatchers.<MapSqlParameterSource[]>any()))
                .thenReturn(new int[]{0});
        CandleMetricsRecorder metrics = mock(CandleMetricsRecorder.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                metrics);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(256265L, bucket)));

        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        verify(jdbc).batchUpdate(sqlCaptor.capture(), org.mockito.ArgumentMatchers.<MapSqlParameterSource[]>any());
        String sql = sqlCaptor.getValue();
        assertTrue(sql.contains("market_candles_1m.data_source = 'LIVE'"));
        assertTrue(sql.contains("market_candles_1m.canonical_instrument_id = EXCLUDED.canonical_instrument_id"));
        verify(metrics).recordCrossProviderIdentityConflict("live");
    }

    @Test
    void upsertBatchDurablyRecordsRejectedConflictsWhenConflictRepositoryIsConfigured() {
        // Part 1 remediation follow-up: WARN logging + a counter alone discard the rejected
        // candidate's actual values. When a CandleIdentityConflictRepository is wired in, every
        // rejected write must be durably recorded for operator review/recovery.
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        when(resolver.resolve(ProviderName.KITE, 256265L)).thenReturn(Optional.of(UUID.randomUUID().toString()));
        when(jdbc.batchUpdate(anyString(), org.mockito.ArgumentMatchers.<MapSqlParameterSource[]>any()))
                .thenReturn(new int[]{0});
        com.marketdata.candle.identity.CandleIdentityConflictRepository conflictRepository =
                mock(com.marketdata.candle.identity.CandleIdentityConflictRepository.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class), conflictRepository);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(256265L, bucket)));

        ArgumentCaptor<com.marketdata.candle.identity.CandleIdentityConflict> captor =
                ArgumentCaptor.forClass(com.marketdata.candle.identity.CandleIdentityConflict.class);
        verify(conflictRepository).record(captor.capture());
        assertEquals("LIVE", captor.getValue().conflictPath());
        assertEquals(256265L, captor.getValue().instrumentToken());
    }

    @Test
    void upsertBatchNeverThrowsWhenConflictAuditLookupFails() {
        // The audit write is best-effort: a failure persisting/looking up the conflict row
        // must never fail the caller's batch.
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        when(resolver.resolve(ProviderName.KITE, 256265L)).thenReturn(Optional.of(UUID.randomUUID().toString()));
        when(jdbc.batchUpdate(anyString(), org.mockito.ArgumentMatchers.<MapSqlParameterSource[]>any()))
                .thenReturn(new int[]{0});
        when(jdbc.queryForList(anyString(), org.mockito.ArgumentMatchers.any(MapSqlParameterSource.class)))
                .thenThrow(new RuntimeException("db down"));
        com.marketdata.candle.identity.CandleIdentityConflictRepository conflictRepository =
                mock(com.marketdata.candle.identity.CandleIdentityConflictRepository.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class), conflictRepository);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        org.junit.jupiter.api.Assertions.assertDoesNotThrow(
                () -> repository.upsertBatch(List.of(candle(256265L, bucket))));
    }

    @Test
    void upsertBatchGeneratedSqlGuardsOnCorrectionSequenceZeroInBothWhereBranches() {
        // R1.15: without this guard, a stale/replayed original live candle arriving after a
        // correction was already applied would silently overwrite the authoritative corrected
        // OHLC values merely because it "is LIVE" and canonical identity still matches.
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class));
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(256265L, bucket)));

        ArgumentCaptor<String> sqlCaptor = ArgumentCaptor.forClass(String.class);
        verify(jdbc).batchUpdate(sqlCaptor.capture(), org.mockito.ArgumentMatchers.<MapSqlParameterSource[]>any());
        String sql = sqlCaptor.getValue();
        long guardOccurrences = sql.lines()
                .filter(line -> line.contains("market_candles_1m.correction_sequence = 0"))
                .count();
        assertEquals(2, guardOccurrences,
                "both the LIVE-row and the promoted-non-LIVE-row WHERE branches must require "
                        + "correction_sequence = 0, otherwise a stale replay could overwrite a correction "
                        + "through whichever branch omits the guard");
    }

    @Test
    void upsertBatchClassifiesAStaleReplayAfterCorrectionSeparatelyFromAGenuineIdentityConflict() {
        // R1.15: a 0-row rejection whose existing row already has correction_sequence > 0 is a
        // stale replay of the pre-correction candle, not a cross-provider identity conflict --
        // it must use the dedicated metric/log path and must NOT be durably recorded as an
        // identity conflict (a corrected row disagreeing with its own earlier value is expected,
        // not a data-quality incident).
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        when(resolver.resolve(ProviderName.KITE, 256265L)).thenReturn(Optional.of(UUID.randomUUID().toString()));
        when(jdbc.batchUpdate(anyString(), org.mockito.ArgumentMatchers.<MapSqlParameterSource[]>any()))
                .thenReturn(new int[]{0});
        when(jdbc.queryForList(anyString(), org.mockito.ArgumentMatchers.any(MapSqlParameterSource.class),
                org.mockito.ArgumentMatchers.eq(Integer.class)))
                .thenReturn(List.of(1)); // existing row's correction_sequence = 1 (already corrected)
        CandleMetricsRecorder metrics = mock(CandleMetricsRecorder.class);
        com.marketdata.candle.identity.CandleIdentityConflictRepository conflictRepository =
                mock(com.marketdata.candle.identity.CandleIdentityConflictRepository.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                metrics, conflictRepository);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(256265L, bucket)));

        verify(metrics).recordStaleReplayAfterCorrection("live");
        verify(metrics, org.mockito.Mockito.never()).recordCrossProviderIdentityConflict(anyString());
        verify(conflictRepository, org.mockito.Mockito.never())
                .record(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void upsertBatchClassifiesARejectionAsAGenuineConflictWhenTheExistingRowWasNeverCorrected() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        when(resolver.resolve(ProviderName.KITE, 256265L)).thenReturn(Optional.of(UUID.randomUUID().toString()));
        when(jdbc.batchUpdate(anyString(), org.mockito.ArgumentMatchers.<MapSqlParameterSource[]>any()))
                .thenReturn(new int[]{0});
        when(jdbc.queryForList(anyString(), org.mockito.ArgumentMatchers.any(MapSqlParameterSource.class),
                org.mockito.ArgumentMatchers.eq(Integer.class)))
                .thenReturn(List.of(0)); // existing row's correction_sequence = 0 (never corrected)
        CandleMetricsRecorder metrics = mock(CandleMetricsRecorder.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                metrics);
        Instant bucket = Instant.parse("2024-01-02T03:45:00Z");

        repository.upsertBatch(List.of(candle(256265L, bucket)));

        verify(metrics).recordCrossProviderIdentityConflict("live");
        verify(metrics, org.mockito.Mockito.never()).recordStaleReplayAfterCorrection(anyString());
    }

    @Test
    void applyCorrectionReturnsIncrementedSequenceFromUpdateReturning() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        CanonicalInstrumentIdResolver resolver = mock(CanonicalInstrumentIdResolver.class);
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class));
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
        JdbcCandleRepository repository = new JdbcCandleRepository(jdbc, resolver, new LiveMarketDataProvider(),
                mock(CandleMetricsRecorder.class));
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
