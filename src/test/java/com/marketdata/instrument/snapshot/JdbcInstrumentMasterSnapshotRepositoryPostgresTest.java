package com.marketdata.instrument.snapshot;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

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

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.ProviderName;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Phase 4 Batch 4.1 integration test against a real Postgres instance (mirrors the pattern in
 * {@code JdbcCanonicalInstrumentRepositoryPostgresTest}): verifies the full snapshot run
 * lifecycle, duplicate-within-run collapsing, and point-in-time "latest usable run" lookup
 * semantics that cannot be exercised meaningfully against an in-memory fake (real
 * {@code ON CONFLICT ... DO NOTHING} / unique-constraint / FK behavior).
 */
class JdbcInstrumentMasterSnapshotRepositoryPostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcInstrumentMasterSnapshotRepository repository;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Instrument master snapshot repository integration test requires an available Docker daemon");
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
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("DROP TABLE IF EXISTS provider_instrument_master_snapshots");
        jdbc.execute("DROP TABLE IF EXISTS instrument_master_snapshot_runs");
        jdbc.execute("""
                CREATE TABLE instrument_master_snapshot_runs (
                    run_id UUID NOT NULL PRIMARY KEY,
                    provider VARCHAR(16) NOT NULL,
                    snapshot_date DATE NOT NULL,
                    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    completed_at TIMESTAMPTZ,
                    run_status VARCHAR(16) NOT NULL,
                    total_parsed INTEGER,
                    total_persisted INTEGER,
                    failure_reason TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """);
        jdbc.execute("""
                CREATE TABLE provider_instrument_master_snapshots (
                    id BIGSERIAL PRIMARY KEY,
                    run_id UUID NOT NULL REFERENCES instrument_master_snapshot_runs (run_id),
                    provider VARCHAR(16) NOT NULL,
                    snapshot_date DATE NOT NULL,
                    provider_instrument_id VARCHAR(64) NOT NULL,
                    instrument_class VARCHAR(16) NOT NULL,
                    underlying VARCHAR(64),
                    expiry_date DATE,
                    strike_price NUMERIC(18, 6),
                    option_type VARCHAR(2),
                    exchange VARCHAR(16) NOT NULL,
                    segment VARCHAR(16) NOT NULL,
                    lot_size INTEGER,
                    tick_size NUMERIC(18, 6),
                    trading_symbol VARCHAR(64) NOT NULL,
                    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    CONSTRAINT uq_snapshot_entry_run_instrument UNIQUE (run_id, provider_instrument_id)
                )
                """);
        repository = new JdbcInstrumentMasterSnapshotRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    private static CanonicalInstrumentAttributes equity(String symbol) {
        return new CanonicalInstrumentAttributes(
                InstrumentClass.EQUITY, symbol, null, null, null,
                "NSE", "NSE", 1, BigDecimal.valueOf(0.05), symbol, null, null);
    }

    @Test
    void startRunCreatesAnInProgressRow() {
        UUID runId = repository.startRun(ProviderName.KITE, LocalDate.of(2025, 6, 10));

        InstrumentMasterSnapshotRun run = repository.findRun(runId).orElseThrow();
        assertThat(run.status()).isEqualTo(SnapshotRunStatus.IN_PROGRESS);
        assertThat(run.provider()).isEqualTo(ProviderName.KITE);
        assertThat(run.snapshotDate()).isEqualTo(LocalDate.of(2025, 6, 10));
        assertThat(run.completedAt()).isNull();
    }

    @Test
    void appendEntriesPersistsRowsAndCompleteRunMarksCompletedWhenAllPersisted() {
        UUID runId = repository.startRun(ProviderName.DHAN, LocalDate.of(2025, 6, 10));

        int persisted = repository.appendEntries(runId, ProviderName.DHAN, LocalDate.of(2025, 6, 10), List.of(
                new InstrumentMasterSnapshotRepository.PendingEntry("100", equity("RELIANCE")),
                new InstrumentMasterSnapshotRepository.PendingEntry("200", equity("TCS"))
        ));
        repository.completeRun(runId, 2, persisted);

        assertThat(persisted).isEqualTo(2);
        InstrumentMasterSnapshotRun run = repository.findRun(runId).orElseThrow();
        assertThat(run.status()).isEqualTo(SnapshotRunStatus.COMPLETED);
        assertThat(run.totalParsed()).isEqualTo(2);
        assertThat(run.totalPersisted()).isEqualTo(2);
        assertThat(run.completedAt()).isNotNull();

        List<InstrumentMasterSnapshotEntry> entries = repository.findEntriesForRun(runId);
        assertThat(entries).hasSize(2);
        assertThat(entries).extracting(InstrumentMasterSnapshotEntry::providerInstrumentId)
                .containsExactlyInAnyOrder("100", "200");
    }

    @Test
    void duplicateProviderInstrumentIdWithinSameRunIsCollapsedNotRejected() {
        UUID runId = repository.startRun(ProviderName.ANGEL_ONE, LocalDate.of(2025, 6, 10));

        int firstBatch = repository.appendEntries(runId, ProviderName.ANGEL_ONE, LocalDate.of(2025, 6, 10), List.of(
                new InstrumentMasterSnapshotRepository.PendingEntry("100", equity("RELIANCE"))
        ));
        int secondBatch = repository.appendEntries(runId, ProviderName.ANGEL_ONE, LocalDate.of(2025, 6, 10), List.of(
                new InstrumentMasterSnapshotRepository.PendingEntry("100", equity("RELIANCE"))
        ));

        assertThat(firstBatch).isEqualTo(1);
        assertThat(secondBatch).isEqualTo(0);
        assertThat(repository.findEntriesForRun(runId)).hasSize(1);
    }

    @Test
    void completeRunMarksPartialWhenFewerPersistedThanParsed() {
        UUID runId = repository.startRun(ProviderName.DHAN, LocalDate.of(2025, 6, 10));
        repository.appendEntries(runId, ProviderName.DHAN, LocalDate.of(2025, 6, 10), List.of(
                new InstrumentMasterSnapshotRepository.PendingEntry("100", equity("RELIANCE"))
        ));

        repository.completeRun(runId, 5, 1);

        assertThat(repository.findRun(runId).orElseThrow().status()).isEqualTo(SnapshotRunStatus.PARTIAL);
    }

    @Test
    void failRunMarksFailedWithReason() {
        UUID runId = repository.startRun(ProviderName.KITE, LocalDate.of(2025, 6, 10));

        repository.failRun(runId, "provider download timed out");

        InstrumentMasterSnapshotRun run = repository.findRun(runId).orElseThrow();
        assertThat(run.status()).isEqualTo(SnapshotRunStatus.FAILED);
        assertThat(run.failureReason()).isEqualTo("provider download timed out");
    }

    @Test
    void findLatestUsableRunReturnsMostRecentCompletedOrPartialRunOnOrBeforeAsOfDateOnly() {
        UUID oldCompleted = repository.startRun(ProviderName.KITE, LocalDate.of(2025, 1, 1));
        repository.completeRun(oldCompleted, 0, 0);

        UUID midPartial = repository.startRun(ProviderName.KITE, LocalDate.of(2025, 3, 1));
        repository.completeRun(midPartial, 5, 3);

        UUID futureFailed = repository.startRun(ProviderName.KITE, LocalDate.of(2025, 12, 1));
        repository.failRun(futureFailed, "boom");

        UUID inProgress = repository.startRun(ProviderName.KITE, LocalDate.of(2025, 6, 1));
        // left IN_PROGRESS deliberately -- must never be returned as "usable"

        Optional<InstrumentMasterSnapshotRun> usable = repository.findLatestUsableRun(ProviderName.KITE, LocalDate.of(2025, 6, 15));

        assertThat(usable).isPresent();
        assertThat(usable.get().runId()).isEqualTo(midPartial);
        assertThat(usable.get().status()).isEqualTo(SnapshotRunStatus.PARTIAL);
    }

    @Test
    void findLatestUsableRunReturnsEmptyWhenNoCompletedOrPartialRunExistsOnOrBeforeAsOfDate() {
        UUID runId = repository.startRun(ProviderName.KITE, LocalDate.of(2025, 6, 10));
        repository.failRun(runId, "boom");

        Optional<InstrumentMasterSnapshotRun> usable = repository.findLatestUsableRun(ProviderName.KITE, LocalDate.of(2025, 6, 15));

        assertThat(usable).isEmpty();
    }
}
