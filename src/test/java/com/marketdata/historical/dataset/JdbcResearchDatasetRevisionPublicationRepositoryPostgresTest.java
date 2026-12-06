package com.marketdata.historical.dataset;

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
 * Validates the real Postgres SQL behind {@link JdbcResearchDatasetRevisionPublicationRepository}
 * (upsert-on-conflict attempt tracking, retryable-row sweep query), mirroring
 * {@code JdbcDatasetManifestPublicationRepositoryPostgresTest} exactly. The table's {@code
 * research_dataset_revision_id} FK (present in the real
 * {@code V28__research_dataset_revision_publications.sql} migration) is intentionally omitted
 * here since this test exercises only this repository's own SQL, not cross-table referential
 * integrity.
 *
 * <p>Requires an available Docker daemon; skipped via {@link TestAbortedException} otherwise.
 */
class JdbcResearchDatasetRevisionPublicationRepositoryPostgresTest {

    private static PostgreSQLContainer<?> postgres;

    private JdbcTemplate jdbc;
    private JdbcResearchDatasetRevisionPublicationRepository repository;

    @BeforeAll
    static void startPostgres() {
        if (!DockerClientFactory.instance().isDockerAvailable()) {
            throw new TestAbortedException("Research dataset revision publication integration test requires an available Docker daemon");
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
        jdbc.execute("DROP TABLE IF EXISTS research_dataset_revision_publications");
        jdbc.execute("""
                CREATE TABLE research_dataset_revision_publications (
                    research_dataset_revision_id   UUID NOT NULL,
                    event_type                     VARCHAR(32) NOT NULL,
                    status                          VARCHAR(16) NOT NULL DEFAULT 'PENDING',
                    attempt_count                  INTEGER NOT NULL DEFAULT 1,
                    last_error                      TEXT,
                    created_at                      TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at                      TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (research_dataset_revision_id, event_type),
                    CONSTRAINT research_dataset_revision_publications_event_type_check
                        CHECK (event_type IN ('REVISION_PUBLISHED', 'REVISION_SUPERSEDED')),
                    CONSTRAINT research_dataset_revision_publications_status_check
                        CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED'))
                )
                """);
        repository = new JdbcResearchDatasetRevisionPublicationRepository(new NamedParameterJdbcTemplate(dataSource));
    }

    @Test
    void recordAttemptInsertsPendingRowOnFirstCall() {
        UUID revisionId = UUID.randomUUID();

        repository.recordAttempt(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        Optional<ResearchDatasetRevisionPublicationRecord> row =
                repository.find(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        assertTrue(row.isPresent());
        assertEquals(ResearchDatasetRevisionPublicationStatus.PENDING, row.get().status());
        assertEquals(1, row.get().attemptCount());
    }

    @Test
    void recordAttemptUpsertsSameLogicalIdentityIncrementingAttemptCountRatherThanDuplicatingRow() {
        UUID revisionId = UUID.randomUUID();

        repository.recordAttempt(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        repository.markFailed(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED, "broker unavailable");
        repository.recordAttempt(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        assertEquals(1, countRows(), "Same (revisionId, eventType) key must update, not duplicate");
        Optional<ResearchDatasetRevisionPublicationRecord> row =
                repository.find(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        assertTrue(row.isPresent());
        assertEquals(2, row.get().attemptCount());
        assertEquals(ResearchDatasetRevisionPublicationStatus.PENDING, row.get().status());
    }

    @Test
    void recordAttemptNeverRegressesAnAlreadyPublishedRow() {
        UUID revisionId = UUID.randomUUID();
        repository.recordAttempt(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        repository.markPublished(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        repository.recordAttempt(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        Optional<ResearchDatasetRevisionPublicationRecord> row =
                repository.find(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        assertTrue(row.isPresent());
        assertEquals(ResearchDatasetRevisionPublicationStatus.PUBLISHED, row.get().status());
    }

    @Test
    void publishedAndSupersededForTheSameRevisionAreTrackedAsSeparateRows() {
        UUID revisionId = UUID.randomUUID();

        repository.recordAttempt(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        repository.markPublished(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        repository.recordAttempt(revisionId, ResearchDatasetRevisionEventType.REVISION_SUPERSEDED);

        assertEquals(2, countRows());
        assertEquals(ResearchDatasetRevisionPublicationStatus.PUBLISHED,
                repository.find(revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED).orElseThrow().status());
        assertEquals(ResearchDatasetRevisionPublicationStatus.PENDING,
                repository.find(revisionId, ResearchDatasetRevisionEventType.REVISION_SUPERSEDED).orElseThrow().status());
    }

    @Test
    void findRetryableExcludesPublishedRowsRowsBelowDelayAndRowsAtMaxAttempts() {
        UUID freshlyPending = UUID.randomUUID();
        UUID published = UUID.randomUUID();
        UUID exhausted = UUID.randomUUID();
        UUID staleEnough = UUID.randomUUID();

        repository.recordAttempt(freshlyPending, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        repository.recordAttempt(published, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        repository.markPublished(published, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        repository.recordAttempt(exhausted, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        for (int i = 0; i < 5; i++) {
            repository.markFailed(exhausted, ResearchDatasetRevisionEventType.REVISION_PUBLISHED, "still failing");
            repository.recordAttempt(exhausted, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        }

        repository.recordAttempt(staleEnough, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        jdbc.update("UPDATE research_dataset_revision_publications SET updated_at = ? WHERE research_dataset_revision_id = ?",
                java.sql.Timestamp.from(Instant.now().minus(1, ChronoUnit.HOURS)), staleEnough);

        List<ResearchDatasetRevisionPublicationRecord> retryable =
                repository.findRetryable(5, Instant.now().minus(1, ChronoUnit.MINUTES));

        assertEquals(1, retryable.size());
        assertEquals(staleEnough, retryable.get(0).researchDatasetRevisionId());
    }

    private int countRows() {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM research_dataset_revision_publications", Integer.class);
        return count == null ? 0 : count;
    }
}
