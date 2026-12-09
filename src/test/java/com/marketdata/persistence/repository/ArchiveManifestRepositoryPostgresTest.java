package com.marketdata.persistence.repository;

import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import javax.sql.DataSource;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Batch 7: Docker-independent real-Postgres validation of {@link ArchiveManifestRepository},
 * which previously had zero test coverage. Exercises {@code save}/{@code findVerifiedManifest}
 * (pre-existing) and the new {@code findPendingRemotePromotion} (Batch 7) against the actual
 * {@code archive_manifests} table (V6), using the same embedded-Postgres-with-stubs pattern as
 * {@code HistoricalArchiveOutboxPostgresTest}: archive_manifests has no cross-table foreign
 * keys, so baselining at V18 and letting Flyway run only V19+ would skip V6 entirely -- instead
 * this test creates the table manually using V6's exact DDL, then runs V19+ to confirm no later
 * migration alters it incompatibly.
 */
class ArchiveManifestRepositoryPostgresTest {

    private static EmbeddedPostgres embeddedPostgres;
    private static DataSource dataSource;

    private JdbcTemplate jdbc;
    private ArchiveManifestRepository repository;

    @BeforeAll
    static void startPostgresAndMigrate() throws IOException {
        embeddedPostgres = EmbeddedPostgres.builder().start();
        dataSource = embeddedPostgres.getPostgresDatabase();

        // V6's exact archive_manifests DDL (has no FK dependencies on other tables).
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE archive_manifests (
                    manifest_id UUID PRIMARY KEY,
                    trading_date DATE NOT NULL,
                    target_table VARCHAR(128) NOT NULL,
                    storage_uri TEXT NOT NULL,
                    record_count BIGINT NOT NULL DEFAULT 0,
                    compressed_size_bytes BIGINT NOT NULL DEFAULT 0,
                    checksum_sha256 VARCHAR(64) NOT NULL,
                    status VARCHAR(32) NOT NULL,
                    error_message TEXT,
                    started_at TIMESTAMPTZ NOT NULL,
                    completed_at TIMESTAMPTZ
                )
                """);
        new JdbcTemplate(dataSource).execute("""
                CREATE INDEX archive_manifests_verified_lookup_idx
                    ON archive_manifests (trading_date, target_table)
                    WHERE status = 'VERIFIED'
                """);
        // Remaining stubs reused verbatim from HistoricalArchiveOutboxPostgresTest's
        // established baseline-at-V18 pattern, needed to satisfy later migrations' FK/ALTER
        // targets (V22, V24, V41) even though this test never queries these tables directly.
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE historical_backfill_jobs (
                    job_id UUID NOT NULL PRIMARY KEY
                )
                """);
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE market_candles_1m (
                    bucket TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL,
                    timeframe TEXT NOT NULL
                )
                """);
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE dataset_manifest_publications (
                    job_id UUID NOT NULL,
                    dataset_version INTEGER NOT NULL,
                    completeness_status VARCHAR(16) NOT NULL,
                    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (job_id, dataset_version, completeness_status)
                )
                """);
        new JdbcTemplate(dataSource).execute("""
                CREATE TABLE canonical_instruments (
                    canonical_instrument_id UUID NOT NULL PRIMARY KEY,
                    instrument_class VARCHAR(16) NOT NULL,
                    underlying VARCHAR(64),
                    expiry_date DATE,
                    strike_price NUMERIC(18, 6),
                    option_type VARCHAR(2),
                    exchange VARCHAR(16) NOT NULL,
                    segment VARCHAR(16) NOT NULL,
                    lot_size INTEGER NOT NULL,
                    tick_size NUMERIC(18, 6) NOT NULL,
                    trading_symbol VARCHAR(64) NOT NULL,
                    status VARCHAR(16) NOT NULL
                )
                """);

        Flyway flyway = Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .baselineVersion("18")
                .baselineDescription("Pre-V19 schema stubbed manually (archive_manifests from V6 above)")
                .baselineOnMigrate(true)
                .load();
        flyway.baseline();
        flyway.migrate();
    }

    @AfterAll
    static void stopPostgres() throws IOException {
        if (embeddedPostgres != null) {
            embeddedPostgres.close();
        }
    }

    @BeforeEach
    void setUp() {
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("TRUNCATE TABLE archive_manifests");
        repository = new ArchiveManifestRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void savePersistsAndFindVerifiedManifestReturnsOnlyVerifiedRowsForExactDateAndTable() {
        LocalDate day = LocalDate.of(2026, 1, 5);
        repository.save(manifest(day, "market_ticks", ArchiveStatus.LOCAL_STAGED));

        assertTrue(repository.findVerifiedManifest(day, "market_ticks").isEmpty());

        repository.save(manifest(day, "market_ticks", ArchiveStatus.VERIFIED));

        Optional<ArchiveManifestEntity> found = repository.findVerifiedManifest(day, "market_ticks");
        assertTrue(found.isPresent());
        assertEquals(ArchiveStatus.VERIFIED, found.get().status());
        assertEquals("market_ticks", found.get().targetTable());
    }

    @Test
    void findPendingRemotePromotionReturnsOnlyLocalStagedAndInProgressOldestFirst() {
        LocalDate oldest = LocalDate.of(2026, 1, 1);
        LocalDate middle = LocalDate.of(2026, 1, 2);
        LocalDate newest = LocalDate.of(2026, 1, 3);

        repository.save(manifest(newest, "market_ticks", ArchiveStatus.LOCAL_STAGED));
        repository.save(manifest(oldest, "market_ticks", ArchiveStatus.IN_PROGRESS));
        repository.save(manifest(middle, "market_ticks", ArchiveStatus.VERIFIED));
        repository.save(manifest(LocalDate.of(2026, 1, 4), "market_ticks", ArchiveStatus.FAILED));

        List<ArchiveManifestEntity> pending = repository.findPendingRemotePromotion("market_ticks");

        assertEquals(2, pending.size());
        assertEquals(oldest, pending.get(0).tradingDate());
        assertEquals(newest, pending.get(1).tradingDate());
    }

    @Test
    void findPendingRemotePromotionIsScopedToTheRequestedTargetTable() {
        repository.save(manifest(LocalDate.of(2026, 1, 1), "market_ticks", ArchiveStatus.LOCAL_STAGED));
        repository.save(manifest(LocalDate.of(2026, 1, 1), "market_depth_snapshots", ArchiveStatus.LOCAL_STAGED));

        List<ArchiveManifestEntity> pending = repository.findPendingRemotePromotion("market_ticks");

        assertEquals(1, pending.size());
        assertEquals("market_ticks", pending.get(0).targetTable());
    }

    private static ArchiveManifestEntity manifest(LocalDate tradingDate, String targetTable, ArchiveStatus status) {
        return new ArchiveManifestEntity(
                UUID.randomUUID(), tradingDate, targetTable,
                "file:///var/archive/" + targetTable + "_" + tradingDate + ".jsonl.gz",
                1000L, 2048L, "a".repeat(64), status, null, Instant.now(), null);
    }
}
