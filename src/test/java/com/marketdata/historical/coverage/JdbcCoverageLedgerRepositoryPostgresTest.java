package com.marketdata.historical.coverage;

import com.marketdata.candle.model.TimeFrame;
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
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validates the real Postgres SQL (ON CONFLICT upsert, partial index creation, candle-day
 * aggregation query) behind {@link JdbcCoverageLedgerRepository} — Capability E / Task 4.1.
 */
class JdbcCoverageLedgerRepositoryPostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcTemplate jdbc;
    private JdbcCoverageLedgerRepository repository;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Coverage ledger integration test requires an available Docker daemon");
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
                CREATE TABLE historical_coverage_ledger (
                    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
                    trading_symbol TEXT NOT NULL,
                    timeframe VARCHAR(8) NOT NULL,
                    trading_date DATE NOT NULL,
                    is_derivative BOOLEAN NOT NULL DEFAULT FALSE,
                    candle_count INTEGER NOT NULL DEFAULT 0,
                    expected_candle_count INTEGER NOT NULL DEFAULT 0,
                    status VARCHAR(16) NOT NULL,
                    first_candle TIMESTAMPTZ,
                    last_candle TIMESTAMPTZ,
                    checked_at TIMESTAMPTZ NOT NULL,
                    source VARCHAR(16) NOT NULL DEFAULT 'SCHEDULED',
                    source_job_id UUID,
                    CONSTRAINT historical_coverage_ledger_status_check
                        CHECK (status IN ('COMPLETE', 'PARTIAL', 'MISSING')),
                    CONSTRAINT historical_coverage_ledger_source_check
                        CHECK (source IN ('SCHEDULED', 'JOB_COMPLETION')),
                    PRIMARY KEY (instrument_token, timeframe, trading_date)
                )
                """);
        jdbc.execute("""
                CREATE INDEX historical_coverage_ledger_gap_idx
                    ON historical_coverage_ledger (trading_date, instrument_token)
                    WHERE status <> 'COMPLETE'
                """);
        jdbc.execute("""
                CREATE TABLE market_candles_1m (
                    bucket TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL,
                    timeframe VARCHAR(8) NOT NULL
                )
                """);
        jdbc.execute("""
                CREATE TABLE historical_backfill_jobs (
                    job_id UUID PRIMARY KEY,
                    instrument_token BIGINT NOT NULL,
                    trading_symbol TEXT NOT NULL,
                    is_derivative BOOLEAN NOT NULL DEFAULT FALSE,
                    timeframe VARCHAR(32) NOT NULL DEFAULT 'MINUTE'
                )
                """);
        repository = new JdbcCoverageLedgerRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void upsertInsertsThenUpdatesOnConflict() {
        LocalDate day = LocalDate.of(2026, 1, 5);
        Instant checkedAt = Instant.parse("2026-01-06T02:35:00Z");
        CoverageLedgerEntry missing = new CoverageLedgerEntry(
                501, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 0, 375, CoverageStatus.MISSING,
                null, null, checkedAt
        );
        repository.upsert(missing);
        assertEquals(1, countLedgerRows());

        CoverageLedgerEntry complete = new CoverageLedgerEntry(
                501, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 375, 375, CoverageStatus.COMPLETE,
                Instant.parse("2026-01-05T03:45:00Z"), Instant.parse("2026-01-05T10:00:00Z"), checkedAt.plusSeconds(60)
        );
        repository.upsert(complete);
        assertEquals(1, countLedgerRows(), "Same (token, timeframe, date) key must update, not duplicate");

        List<CoverageLedgerEntry> gaps = repository.findGaps(501, TimeFrame.ONE_MINUTE, day, day);
        assertTrue(gaps.isEmpty(), "Updated row is COMPLETE, so it must not appear as a gap");
    }

    @Test
    void upsertPersistsAndOverwritesJobCompletionLineage() {
        LocalDate day = LocalDate.of(2026, 1, 5);
        UUID jobId = UUID.randomUUID();
        CoverageLedgerEntry scheduled = new CoverageLedgerEntry(
                501, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 100, 375, CoverageStatus.PARTIAL,
                null, null, Instant.now(), CoverageSource.SCHEDULED, null
        );
        repository.upsert(scheduled);
        List<CoverageLedgerEntry> gapsAfterScheduled = repository.findGaps(501, TimeFrame.ONE_MINUTE, day, day);
        assertEquals(CoverageSource.SCHEDULED, gapsAfterScheduled.get(0).source());
        assertEquals(null, gapsAfterScheduled.get(0).sourceJobId());

        CoverageLedgerEntry fromJob = new CoverageLedgerEntry(
                501, "NIFTY", TimeFrame.ONE_MINUTE, day, false, 375, 375, CoverageStatus.COMPLETE,
                Instant.now(), Instant.now(), Instant.now(), CoverageSource.JOB_COMPLETION, jobId
        );
        repository.upsert(fromJob);
        assertEquals(1, countLedgerRows(), "Same (token, timeframe, date) key must update, not duplicate");
        List<CoverageLedgerEntry> gapsAfterJob = repository.findGaps(501, TimeFrame.ONE_MINUTE, day, day);
        assertTrue(gapsAfterJob.isEmpty(), "Now COMPLETE, so no longer a gap");
    }

    @Test
    void findGapsExcludesCompleteRows() {
        LocalDate day1 = LocalDate.of(2026, 1, 5);
        LocalDate day2 = LocalDate.of(2026, 1, 6);
        repository.upsert(new CoverageLedgerEntry(501, "NIFTY", TimeFrame.ONE_MINUTE, day1, false,
                0, 375, CoverageStatus.MISSING, null, null, Instant.now()));
        repository.upsert(new CoverageLedgerEntry(501, "NIFTY", TimeFrame.ONE_MINUTE, day2, false,
                375, 375, CoverageStatus.COMPLETE, Instant.now(), Instant.now(), Instant.now()));

        List<CoverageLedgerEntry> gaps = repository.findGaps(501, TimeFrame.ONE_MINUTE, day1, day2);
        assertEquals(1, gaps.size());
        assertEquals(day1, gaps.get(0).tradingDate());
        assertEquals(CoverageStatus.MISSING, gaps.get(0).status());
    }

    @Test
    void countCandlesForDayAggregatesOnlyMatchingDayAndTimeframe() {
        long token = 777;
        insertCandle(token, "1m", "2026-01-05T04:00:00Z");
        insertCandle(token, "1m", "2026-01-05T04:01:00Z");
        insertCandle(token, "1m", "2026-01-06T04:00:00Z"); // different day, excluded
        insertCandle(token, "5m", "2026-01-05T04:00:00Z"); // different timeframe, excluded

        CandleDayCount count = repository.countCandlesForDay(token, TimeFrame.ONE_MINUTE, LocalDate.of(2026, 1, 5));
        assertEquals(2, count.candleCount());
    }

    @Test
    void findDistinctBackfilledInstrumentsReturnsEachTokenOnceWithItsTimeframe() {
        insertBackfillJob(501, "NIFTY", false, "MINUTE");
        insertBackfillJob(501, "NIFTY", false, "MINUTE");
        insertBackfillJob(256265, "NIFTY-FUT", true, "FIVE_MINUTE");

        List<BackfilledInstrument> instruments = repository.findDistinctBackfilledInstruments();
        assertEquals(2, instruments.size());
        assertTrue(instruments.stream().anyMatch(i -> i.instrumentToken() == 501 && i.timeframe() == TimeFrame.ONE_MINUTE));
        assertTrue(instruments.stream().anyMatch(i -> i.instrumentToken() == 256265 && i.timeframe() == TimeFrame.FIVE_MINUTE));
    }

    private int countLedgerRows() {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM historical_coverage_ledger", Integer.class);
        return count == null ? 0 : count;
    }

    private void insertCandle(long token, String timeframe, String isoInstant) {
        jdbc.update("INSERT INTO market_candles_1m (bucket, instrument_token, timeframe) VALUES (?, ?, ?)",
                java.sql.Timestamp.from(Instant.parse(isoInstant).atZone(ZoneOffset.UTC).toInstant()), token, timeframe);
    }

    private void insertBackfillJob(long token, String symbol, boolean isDerivative, String timeframe) {
        jdbc.update("INSERT INTO historical_backfill_jobs (job_id, instrument_token, trading_symbol, is_derivative, timeframe) VALUES (?, ?, ?, ?, ?)",
                UUID.randomUUID(), token, symbol, isDerivative, timeframe);
    }
}
