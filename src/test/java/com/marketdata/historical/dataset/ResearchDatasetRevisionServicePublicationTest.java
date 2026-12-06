package com.marketdata.historical.dataset;

import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Batch 5.4: verifies {@link ResearchDatasetRevisionService#publishRevision} requests reliable
 * Kafka publication for a newly-created revision (and for the revision it supersedes, when one
 * existed), but issues no publication request at all on a no-op refresh — using mocked
 * repositories so this does not require a real database (see
 * {@code DatasetProcessingFoundationPostgresTest} for the full end-to-end Postgres coverage of
 * {@link #publishRevision}'s transactional/locking behavior, unaffected by this change).
 */
class ResearchDatasetRevisionServicePublicationTest {

    private final ResearchDatasetRepository datasetRepository = mock(ResearchDatasetRepository.class);
    private final ResearchDatasetRevisionRepository revisionRepository = mock(ResearchDatasetRevisionRepository.class);
    private final ResearchDatasetConstituentRepository constituentRepository = mock(ResearchDatasetConstituentRepository.class);
    private final DatasetProcessingJobRepository jobRepository = mock(DatasetProcessingJobRepository.class);
    private final ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);

    private final ResearchDatasetRevisionService service = new ResearchDatasetRevisionService(
            datasetRepository, revisionRepository, constituentRepository, jobRepository, eventPublisher);

    @Test
    void requestsPublicationOfTheNewRevisionWhenNoPriorRevisionExisted() {
        UUID datasetId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        ResearchDataset locked = new ResearchDataset(datasetId, "key", java.util.Map.of(), List.of("1m"), "KITE",
                Instant.now(), 0);
        when(datasetRepository.lockForUpdate(datasetId)).thenReturn(locked);
        when(revisionRepository.findLatestPublished(datasetId)).thenReturn(Optional.empty());
        ResearchDatasetRevision newRevision = revision(UUID.randomUUID(), datasetId, 1);
        when(revisionRepository.insertPublished(eq(datasetId), eq(1), anyInt(), any(Instant.class), any(Instant.class),
                any(RevisionCompletenessStatus.class), any(String.class), eq(jobId)))
                .thenReturn(newRevision);
        when(jobRepository.markCompleted(jobId)).thenReturn(true);

        service.publishRevision(datasetId, 1, Instant.now(), Instant.now(), RevisionCompletenessStatus.COMPLETE,
                List.of(contribution()), jobId);

        verify(eventPublisher).publishEvent(new ResearchDatasetRevisionPublicationRequested(
                newRevision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED));
        verify(eventPublisher, never()).publishEvent(org.mockito.ArgumentMatchers.<Object>argThat(e ->
                e instanceof ResearchDatasetRevisionPublicationRequested r
                        && r.eventType() == ResearchDatasetRevisionEventType.REVISION_SUPERSEDED));
    }

    @Test
    void requestsSupersedePublicationForThePriorRevisionWhenOneExisted() {
        UUID datasetId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        ResearchDataset locked = new ResearchDataset(datasetId, "key", java.util.Map.of(), List.of("1m"), "KITE",
                Instant.now(), 1);
        when(datasetRepository.lockForUpdate(datasetId)).thenReturn(locked);
        ResearchDatasetRevision prior = revision(UUID.randomUUID(), datasetId, 1);
        when(revisionRepository.findLatestPublished(datasetId)).thenReturn(Optional.of(prior));
        ResearchDatasetRevision newRevision = revision(UUID.randomUUID(), datasetId, 2);
        when(revisionRepository.insertPublished(eq(datasetId), eq(2), anyInt(), any(Instant.class), any(Instant.class),
                any(RevisionCompletenessStatus.class), any(String.class), eq(jobId)))
                .thenReturn(newRevision);
        when(jobRepository.markCompleted(jobId)).thenReturn(true);

        // Different content hash than "hash-1" (prior's) so this is not treated as a no-op refresh.
        service.publishRevision(datasetId, 1, Instant.now(), Instant.now(), RevisionCompletenessStatus.COMPLETE,
                List.of(contribution()), jobId);

        verify(eventPublisher).publishEvent(new ResearchDatasetRevisionPublicationRequested(
                newRevision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED));
        verify(eventPublisher).publishEvent(new ResearchDatasetRevisionPublicationRequested(
                prior.id(), ResearchDatasetRevisionEventType.REVISION_SUPERSEDED));
    }

    @Test
    void issuesNoPublicationRequestOnANoOpRefresh() {
        UUID datasetId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T00:00:00Z");
        Instant to = Instant.parse("2025-01-02T00:00:00Z");
        List<ConstituentContribution> contributions = List.of(contribution());
        String contentHash = RevisionContentHasher.hash(from, to, RevisionCompletenessStatus.COMPLETE,
                ConstituentDeduplicator.dedupe(contributions).stream()
                        .map(ConstituentDeduplicator.Winner::contribution).toList());
        ResearchDatasetRevision existingLatest = new ResearchDatasetRevision(
                UUID.randomUUID(), datasetId, 1, 1, from, to, RevisionCompletenessStatus.COMPLETE, contentHash,
                RevisionStatus.PUBLISHED, UUID.randomUUID(), Instant.now(), Instant.now());
        ResearchDataset locked = new ResearchDataset(datasetId, "key", java.util.Map.of(), List.of("1m"), "KITE",
                Instant.now(), 1);
        when(datasetRepository.lockForUpdate(datasetId)).thenReturn(locked);
        when(revisionRepository.findLatestPublished(datasetId)).thenReturn(Optional.of(existingLatest));
        when(jobRepository.markCompleted(jobId)).thenReturn(true);

        ResearchDatasetRevisionService.PublishResult result = service.publishRevision(
                datasetId, 1, from, to, RevisionCompletenessStatus.COMPLETE, contributions, jobId);

        org.junit.jupiter.api.Assertions.assertFalse(result.created());
        verify(eventPublisher, never()).publishEvent(any());
    }

    private static ResearchDatasetRevision revision(UUID id, UUID datasetId, int number) {
        Instant from = Instant.parse("2025-01-01T00:00:00Z");
        Instant to = Instant.parse("2025-01-02T00:00:00Z");
        return new ResearchDatasetRevision(id, datasetId, number, 1, from, to, RevisionCompletenessStatus.COMPLETE,
                "hash-" + number, RevisionStatus.PUBLISHED, UUID.randomUUID(), Instant.now(), Instant.now());
    }

    private static ConstituentContribution contribution() {
        return new ConstituentContribution(256265L, UUID.randomUUID(), "1m", LocalDate.of(2025, 1, 1),
                ConstituentAvailabilityStatus.AVAILABLE, UUID.randomUUID(), Instant.now(), 375);
    }
}
