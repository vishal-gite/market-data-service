package com.marketdata.historical.dataset;

import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Batch 5.4: verifies {@link ResearchDatasetRevisionPublicationService} mirrors
 * {@code DatasetManifestService#publishReliably}'s dedup/never-throw/outbox contract.
 */
class ResearchDatasetRevisionPublicationServiceTest {

    private final ResearchDatasetRevisionRepository revisionRepository = mock(ResearchDatasetRevisionRepository.class);
    private final KafkaResearchDatasetRevisionEventPublisher eventPublisher = mock(KafkaResearchDatasetRevisionEventPublisher.class);
    private final ResearchDatasetRevisionPublicationRepository publicationRepository =
            mock(ResearchDatasetRevisionPublicationRepository.class);
    private final HistoricalProcessingMetrics metrics = mock(HistoricalProcessingMetrics.class);
    private final ResearchDatasetRevisionPublicationService service = new ResearchDatasetRevisionPublicationService(
            revisionRepository, eventPublisher, publicationRepository, metrics);

    @Test
    void recordsAttemptAndMarksPublishedWhenKafkaSendSucceeds() {
        ResearchDatasetRevision revision = revision();
        when(revisionRepository.findById(revision.id())).thenReturn(Optional.of(revision));
        when(publicationRepository.find(revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED))
                .thenReturn(Optional.empty());
        when(eventPublisher.publish(any())).thenReturn(CompletableFuture.completedFuture(null));

        service.publishReliably(revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        verify(publicationRepository).recordAttempt(revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        verify(publicationRepository, timeout(2000)).markPublished(
                revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
    }

    @Test
    void marksFailedWhenKafkaSendFails() {
        ResearchDatasetRevision revision = revision();
        when(revisionRepository.findById(revision.id())).thenReturn(Optional.of(revision));
        when(publicationRepository.find(revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED))
                .thenReturn(Optional.empty());
        CompletableFuture<Void> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(eventPublisher.publish(any())).thenReturn(failed);

        service.publishReliably(revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        verify(publicationRepository, timeout(2000)).markFailed(
                eq(revision.id()), eq(ResearchDatasetRevisionEventType.REVISION_PUBLISHED), any());
    }

    @Test
    void skipsDuplicatePublicationWhenAlreadyPublished() {
        ResearchDatasetRevision revision = revision();
        when(revisionRepository.findById(revision.id())).thenReturn(Optional.of(revision));
        when(publicationRepository.find(revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED))
                .thenReturn(Optional.of(new ResearchDatasetRevisionPublicationRecord(
                        revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED,
                        ResearchDatasetRevisionPublicationStatus.PUBLISHED, 1, null, Instant.now(), Instant.now())));

        service.publishReliably(revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        verify(publicationRepository, never()).recordAttempt(any(), any());
        verify(eventPublisher, never()).publish(any());
    }

    @Test
    void doesNothingWhenRevisionNoLongerExists() {
        UUID missingId = UUID.randomUUID();
        when(revisionRepository.findById(missingId)).thenReturn(Optional.empty());

        service.publishReliably(missingId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        verify(publicationRepository, never()).recordAttempt(any(), any());
        verify(eventPublisher, never()).publish(any());
    }

    private static ResearchDatasetRevision revision() {
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        return new ResearchDatasetRevision(
                UUID.randomUUID(), UUID.randomUUID(), 1, 1, from, to,
                RevisionCompletenessStatus.COMPLETE, "hash", RevisionStatus.PUBLISHED,
                UUID.randomUUID(), from, to);
    }
}
