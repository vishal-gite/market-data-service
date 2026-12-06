package com.marketdata.migration;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Phase 3 Task 5.2 (Risk R11): {@code V15__timescaledb_compression_policy.sql} declares
 * {@code add_compression_policy} calls, but TimescaleDB-specific functions
 * (hypertables, {@code timescaledb_information.jobs}) do not exist on plain
 * {@code postgres:*} images, so the existing Postgres-backed repository tests cannot
 * exercise it. This test runs the real Flyway migration chain (not a reimplementation)
 * against the same {@code timescale/timescaledb-ha:pg16} image used in
 * {@code docker-compose.yml}, then asserts a {@code policy_compression} job is actually
 * registered for both {@code market_ticks} and {@code market_candles_1m} -- i.e. that the
 * policy was not just declared in SQL but is live in {@code timescaledb_information.jobs}.
 */
class TimescaleCompressionPolicyMigrationTest {

    private static PostgreSQLContainer<?> timescale;

    private static JdbcTemplate jdbc;

    @BeforeAll
    static void migrateAgainstRealTimescaleDb() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Compression policy migration test requires an available Docker daemon");
        }
        timescale = new PostgreSQLContainer<>(
                DockerImageName.parse("timescale/timescaledb-ha:pg16").asCompatibleSubstituteFor("postgres"));
        timescale.start();

        Flyway flyway = Flyway.configure()
                .dataSource(timescale.getJdbcUrl(), timescale.getUsername(), timescale.getPassword())
                .locations("classpath:db/migration")
                .load();
        flyway.migrate();

        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                timescale.getJdbcUrl(), timescale.getUsername(), timescale.getPassword());
        jdbc = new JdbcTemplate(dataSource);
    }

    @AfterAll
    static void stopTimescale() {
        if (timescale != null) {
            timescale.stop();
        }
    }

    @Test
    void compressionPolicyJobIsRegisteredForMarketTicks() {
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM timescaledb_information.jobs "
                        + "WHERE proc_name = 'policy_compression' AND hypertable_name = 'market_ticks'",
                Long.class);
        assertEquals(1L, count);
    }

    @Test
    void compressionPolicyJobIsRegisteredForMarketCandles1m() {
        Long count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM timescaledb_information.jobs "
                        + "WHERE proc_name = 'policy_compression' AND hypertable_name = 'market_candles_1m'",
                Long.class);
        assertEquals(1L, count);
    }
}
