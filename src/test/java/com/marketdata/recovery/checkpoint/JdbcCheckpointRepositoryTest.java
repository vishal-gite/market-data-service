package com.marketdata.recovery.checkpoint;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class JdbcCheckpointRepositoryTest {

    @Test
    void upsertKeepsTickAndCandleProgressMonotonic() {
        NamedParameterJdbcTemplate jdbc = mock(NamedParameterJdbcTemplate.class);
        JdbcCheckpointRepository repository = new JdbcCheckpointRepository(jdbc);
        StreamCheckpoint checkpoint = new StreamCheckpoint(
                501L,
                Instant.parse("2026-11-11T04:00:00Z"),
                Instant.parse("2026-11-11T03:59:00Z"),
                125L,
                16L,
                "test",
                Instant.parse("2026-11-11T04:00:01Z")
        );

        repository.upsertBatch(List.of(checkpoint));

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbc).batchUpdate(sql.capture(), any(MapSqlParameterSource[].class));
        assertTrue(sql.getValue().contains("GREATEST(stream_checkpoints.last_tick_time, EXCLUDED.last_tick_time)"));
        assertTrue(sql.getValue().contains("GREATEST(stream_checkpoints.last_candle_bucket, EXCLUDED.last_candle_bucket)"));
        assertTrue(sql.getValue().contains("WHEN EXCLUDED.last_tick_time >= stream_checkpoints.last_tick_time"));
        assertTrue(sql.getValue().contains("ELSE stream_checkpoints.last_cumulative_volume"));
        assertTrue(sql.getValue().contains("ELSE stream_checkpoints.last_open_interest"));
    }
}
