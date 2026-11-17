package com.marketdata.recovery.checkpoint;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class JdbcCheckpointRepositoryPostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcTemplate jdbc;
    private JdbcCheckpointRepository repository;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Checkpoint integration test requires an available Docker daemon");
        }
        postgres = new PostgreSQLContainer<>("postgres:16-alpine");
        postgres.start();
    }

    @AfterAll
    static void stopPostgres() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @BeforeEach
    void setUp() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()
        );
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("""
                CREATE TABLE stream_checkpoints (
                    instrument_token BIGINT PRIMARY KEY,
                    last_tick_time TIMESTAMPTZ NOT NULL,
                    last_candle_bucket TIMESTAMPTZ,
                    last_cumulative_volume BIGINT NOT NULL,
                    last_open_interest BIGINT NOT NULL,
                    instance_id TEXT NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL
                )
                """);
        repository = new JdbcCheckpointRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void staleCheckpointCannotRegressPersistedTickCandleOrCumulativeValues() {
        Instant latestTick = Instant.parse("2026-11-14T09:30:00Z");
        Instant latestCandle = Instant.parse("2026-11-14T09:29:00Z");
        StreamCheckpoint current = new StreamCheckpoint(
                501L, latestTick, latestCandle, 125L, 16L, "instance-new",
                Instant.parse("2026-11-14T09:30:01Z")
        );
        StreamCheckpoint stale = new StreamCheckpoint(
                501L, latestTick.minusSeconds(1), latestCandle.minusSeconds(60),
                120L, 15L, "instance-old", Instant.parse("2026-11-14T09:30:02Z")
        );

        repository.upsertBatch(List.of(current));
        repository.upsertBatch(List.of(stale));

        StreamCheckpoint persisted = repository.findByToken(501L).orElseThrow();
        assertEquals(latestTick, persisted.lastTickTime());
        assertEquals(latestCandle, persisted.lastCandleBucket());
        assertEquals(125L, persisted.lastCumulativeVolume());
        assertEquals(16L, persisted.lastOpenInterest());
    }
}
