package com.marketdata.historical.export;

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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validates the real Postgres SQL behind {@link JdbcExportJobRepository} (insert-with-dedup,
 * guarded status transitions, stuck-RUNNING sweep query), mirroring {@code
 * JdbcResearchDatasetRevisionPublicationRepositoryPostgresTest}. The {@code research_datasets}/
 * {@code research_dataset_revisions} FKs present in the real {@code V29__export_jobs.sql}
 * migration are intentionally omitted here since this test exercises only this repository's own
 * SQL, not cross-table referential integrity.
 *
 * <p>Requires an available Docker daemon; skipped via {@link TestAbortedException} otherwise.
 */
class JdbcExportJobRepositoryPostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcTemplate jdbc;
    private JdbcExportJobRepository repository;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Export job repository integration test requires an available Docker daemon");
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
        jdbc.execute("DROP TABLE IF EXISTS export_jobs");
        jdbc.execute("""
                CREATE TABLE export_jobs (
                    id                          UUID PRIMARY KEY,
                    research_dataset_id         UUID NOT NULL,
                    research_dataset_revision_id UUID NOT NULL,
                    canonical_instrument_id     UUID NOT NULL,
                    timeframe                   VARCHAR(16) NOT NULL,
                    from_time                   TIMESTAMPTZ NOT NULL,
                    to_time                     TIMESTAMPTZ NOT NULL,
                    status                      VARCHAR(16) NOT NULL DEFAULT 'PENDING',
                    idempotency_key             VARCHAR(128) NOT NULL UNIQUE,
                    object_key                  VARCHAR(512),
                    resolved_snapshot_id        BIGINT,
                    row_count                   BIGINT,
                    size_bytes                  BIGINT,
                    truncated                   BOOLEAN,
                    download_url                TEXT,
                    download_url_expires_at     TIMESTAMPTZ,
                    failure_reason              TEXT,
                    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
                    started_at                  TIMESTAMPTZ,
                    completed_at                TIMESTAMPTZ,
                    CONSTRAINT export_jobs_status_check
                        CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED'))
                )
                """);
        repository = new JdbcExportJobRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void insertPendingCreatesNewRow() {
        ExportJob job = insertSampleJob("key-1");

        assertEquals(ExportJobStatus.PENDING, job.status());
        assertEquals("key-1", job.idempotencyKey());
        assertTrue(repository.findById(job.id()).isPresent());
    }

    @Test
    void insertPendingIsIdempotentOnSameKey() {
        ExportJob first = insertSampleJob("key-dup");
        ExportJob second = insertSampleJob("key-dup");

        assertEquals(first.id(), second.id());
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM export_jobs WHERE idempotency_key = 'key-dup'", Integer.class);
        assertEquals(1, count);
    }

    @Test
    void markRunningTransitionsPendingToRunning() {
        ExportJob job = insertSampleJob("key-2");

        assertTrue(repository.markRunning(job.id()));

        ExportJob reloaded = repository.findById(job.id()).orElseThrow();
        assertEquals(ExportJobStatus.RUNNING, reloaded.status());
        assertTrue(reloaded.startedAt() != null);
    }

    @Test
    void markRunningFailsWhenAlreadyRunning() {
        ExportJob job = insertSampleJob("key-3");
        repository.markRunning(job.id());

        assertFalse(repository.markRunning(job.id()));
    }

    @Test
    void markCompletedTransitionsRunningToCompletedWithPayload() {
        ExportJob job = insertSampleJob("key-4");
        repository.markRunning(job.id());
        Instant expiresAt = Instant.now().plus(1, ChronoUnit.HOURS);

        assertTrue(repository.markCompleted(job.id(), "exports/key-4.parquet", 777L, 500, 4096,
                true, "https://garage.local/exports/key-4.parquet", expiresAt));

        ExportJob reloaded = repository.findById(job.id()).orElseThrow();
        assertEquals(ExportJobStatus.COMPLETED, reloaded.status());
        assertEquals("exports/key-4.parquet", reloaded.objectKey());
        assertEquals(777L, reloaded.resolvedSnapshotId());
        assertEquals(500L, reloaded.rowCount());
        assertEquals(4096L, reloaded.sizeBytes());
        assertTrue(reloaded.truncated());
        assertEquals("https://garage.local/exports/key-4.parquet", reloaded.downloadUrl());
    }

    @Test
    void markCompletedFailsWhenNotRunning() {
        ExportJob job = insertSampleJob("key-5");

        assertFalse(repository.markCompleted(job.id(), "key", null, 0, 0, false, null, null));
    }

    @Test
    void markFailedTransitionsRunningToFailedWithReason() {
        ExportJob job = insertSampleJob("key-6");
        repository.markRunning(job.id());

        assertTrue(repository.markFailed(job.id(), "subprocess timed out"));

        ExportJob reloaded = repository.findById(job.id()).orElseThrow();
        assertEquals(ExportJobStatus.FAILED, reloaded.status());
        assertEquals("subprocess timed out", reloaded.failureReason());
    }

    @Test
    void findStuckRunningReturnsOnlyRowsOlderThanThreshold() {
        ExportJob freshJob = insertSampleJob("key-fresh");
        repository.markRunning(freshJob.id());

        ExportJob staleJob = insertSampleJob("key-stale");
        repository.markRunning(staleJob.id());
        jdbc.update("UPDATE export_jobs SET started_at = ? WHERE id = ?",
                java.sql.Timestamp.from(Instant.now().minus(1, ChronoUnit.HOURS)), staleJob.id());

        List<ExportJob> stuck = repository.findStuckRunning(Instant.now().minus(10, ChronoUnit.MINUTES));

        assertEquals(1, stuck.size());
        assertEquals(staleJob.id(), stuck.get(0).id());
    }

    private ExportJob insertSampleJob(String idempotencyKey) {
        return repository.insertPending(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "1m",
                Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"), idempotencyKey);
    }
}
