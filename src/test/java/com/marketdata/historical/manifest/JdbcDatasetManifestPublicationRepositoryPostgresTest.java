package com.marketdata.historical.manifest;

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
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validates the real Postgres SQL (upsert-on-conflict attempt tracking, retryable-row sweep
 * query, partial index) behind {@link JdbcDatasetManifestPublicationRepository} — Phase 4.3
 * reliability fix.
 *
 * <p><b>Runtime validation status:</b> requires an available Docker daemon (via
 * {@link DockerClientFactory}); skipped (via {@link TestAbortedException}) in sandboxes without
 * Docker, exactly like the sibling {@code JdbcCoverageLedgerRepositoryPostgresTest}. See
 * {@code docs/service-1-phase4/PHASE_4_RUNTIME_VALIDATION_PENDING.md} for current status.
 */
class JdbcDatasetManifestPublicationRepositoryPostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcTemplate jdbc;
    private JdbcDatasetManifestPublicationRepository repository;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Dataset manifest publication integration test requires an available Docker daemon");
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
                CREATE TABLE dataset_manifest_publications (
                    job_id               UUID NOT NULL,
                    dataset_version      INTEGER NOT NULL,
                    completeness_status  VARCHAR(16) NOT NULL,
                    dataset_id           VARCHAR(256) NOT NULL,
                    status               VARCHAR(16) NOT NULL DEFAULT 'PENDING',
                    attempt_count        INTEGER NOT NULL DEFAULT 1,
                    last_error           TEXT,
                    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (job_id, dataset_version, completeness_status),
                    CONSTRAINT dataset_manifest_publications_status_check
                        CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
                    CONSTRAINT dataset_manifest_publications_completeness_check
                        CHECK (completeness_status IN ('COMPLETE', 'PARTIAL', 'FAILED'))
                )
                """);
        jdbc.execute("""
                CREATE INDEX dataset_manifest_publications_retryable_idx
                    ON dataset_manifest_publications (updated_at)
                    WHERE status <> 'PUBLISHED'
                """);
        repository = new JdbcDatasetManifestPublicationRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void recordAttemptInsertsPendingRowOnFirstCall() {
        UUID jobId = UUID.randomUUID();

        repository.recordAttempt(jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-1");

        Optional<DatasetManifestPublicationRecord> row = repository.find(jobId, 1, DatasetCompletenessStatus.COMPLETE);
        assertTrue(row.isPresent());
        assertEquals(DatasetManifestPublicationStatus.PENDING, row.get().status());
        assertEquals(1, row.get().attemptCount());
    }

    @Test
    void recordAttemptUpsertsSameLogicalIdentityIncrementingAttemptCountRatherThanDuplicatingRow() {
        UUID jobId = UUID.randomUUID();

        repository.recordAttempt(jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-1");
        repository.markFailed(jobId, 1, DatasetCompletenessStatus.COMPLETE, "broker unavailable");
        repository.recordAttempt(jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-1");

        assertEquals(1, countRows(), "Same (job, datasetVersion, completenessStatus) key must update, not duplicate");
        Optional<DatasetManifestPublicationRecord> row = repository.find(jobId, 1, DatasetCompletenessStatus.COMPLETE);
        assertTrue(row.isPresent());
        assertEquals(2, row.get().attemptCount());
        assertEquals(DatasetManifestPublicationStatus.PENDING, row.get().status(), "Retried after failure resets to PENDING");
    }

    @Test
    void recordAttemptNeverRegressesAnAlreadyPublishedRow() {
        UUID jobId = UUID.randomUUID();
        repository.recordAttempt(jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-1");
        repository.markPublished(jobId, 1, DatasetCompletenessStatus.COMPLETE);

        // Simulates a duplicate terminal-event / manual-publish-after-auto-publish race.
        repository.recordAttempt(jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-1");

        Optional<DatasetManifestPublicationRecord> row = repository.find(jobId, 1, DatasetCompletenessStatus.COMPLETE);
        assertTrue(row.isPresent());
        assertEquals(DatasetManifestPublicationStatus.PUBLISHED, row.get().status());
    }

    @Test
    void distinctCompletenessStatusOutcomesForTheSameJobAreTrackedAsSeparateRows() {
        UUID jobId = UUID.randomUUID();

        repository.recordAttempt(jobId, 1, DatasetCompletenessStatus.PARTIAL, "dataset-1");
        repository.markPublished(jobId, 1, DatasetCompletenessStatus.PARTIAL);
        // Job resumed and later completed cleanly -- a genuinely new logical outcome.
        repository.recordAttempt(jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-1");

        assertEquals(2, countRows());
        assertTrue(repository.find(jobId, 1, DatasetCompletenessStatus.PARTIAL)
                .map(r -> r.status() == DatasetManifestPublicationStatus.PUBLISHED).orElse(false));
        assertTrue(repository.find(jobId, 1, DatasetCompletenessStatus.COMPLETE)
                .map(r -> r.status() == DatasetManifestPublicationStatus.PENDING).orElse(false));
    }

    @Test
    void findRetryableExcludesPublishedRowsRowsBelowDelayAndRowsAtMaxAttempts() {
        UUID freshlyPending = UUID.randomUUID();
        UUID published = UUID.randomUUID();
        UUID exhausted = UUID.randomUUID();
        UUID staleEnough = UUID.randomUUID();

        repository.recordAttempt(freshlyPending, 1, DatasetCompletenessStatus.COMPLETE, "dataset-1");

        repository.recordAttempt(published, 1, DatasetCompletenessStatus.COMPLETE, "dataset-2");
        repository.markPublished(published, 1, DatasetCompletenessStatus.COMPLETE);

        repository.recordAttempt(exhausted, 1, DatasetCompletenessStatus.COMPLETE, "dataset-3");
        for (int i = 0; i < 5; i++) {
            repository.markFailed(exhausted, 1, DatasetCompletenessStatus.COMPLETE, "still failing");
            repository.recordAttempt(exhausted, 1, DatasetCompletenessStatus.COMPLETE, "dataset-3");
        }

        repository.recordAttempt(staleEnough, 1, DatasetCompletenessStatus.COMPLETE, "dataset-4");
        jdbc.update("UPDATE dataset_manifest_publications SET updated_at = ? WHERE job_id = ?",
                java.sql.Timestamp.from(Instant.now().minus(1, ChronoUnit.HOURS)), staleEnough);

        List<DatasetManifestPublicationRecord> retryable =
                repository.findRetryable(5, Instant.now().minus(1, ChronoUnit.MINUTES));

        assertEquals(1, retryable.size());
        assertEquals(staleEnough, retryable.get(0).jobId());
    }

    private int countRows() {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM dataset_manifest_publications", Integer.class);
        return count == null ? 0 : count;
    }
}
