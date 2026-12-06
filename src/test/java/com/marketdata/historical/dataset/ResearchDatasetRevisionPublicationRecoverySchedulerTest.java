package com.marketdata.historical.dataset;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ResearchDatasetRevisionPublicationRecoverySchedulerTest {

    private final ResearchDatasetRevisionPublicationService publicationService = mock(ResearchDatasetRevisionPublicationService.class);
    private final ResearchDatasetRevisionPublicationRecoveryScheduler scheduler =
            new ResearchDatasetRevisionPublicationRecoveryScheduler(publicationService, 5, 300);

    @Test
    void retriesEachRetryableRowFoundByTheRepository() {
        UUID revisionA = UUID.randomUUID();
        UUID revisionB = UUID.randomUUID();
        when(publicationService.findRetryable(eq(5), any(Instant.class))).thenReturn(List.of(
                record(revisionA), record(revisionB)
        ));

        scheduler.retryPendingPublications();

        verify(publicationService).retryPublication(revisionA, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        verify(publicationService).retryPublication(revisionB, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
    }

    @Test
    void doesNothingWhenNoRowsAreRetryable() {
        when(publicationService.findRetryable(anyInt(), any(Instant.class))).thenReturn(List.of());

        scheduler.retryPendingPublications();

        verify(publicationService, never()).retryPublication(any(), any());
    }

    @Test
    void continuesSweepingRemainingRowsWhenOneRetryThrowsUnexpectedly() {
        UUID failing = UUID.randomUUID();
        UUID succeeding = UUID.randomUUID();
        when(publicationService.findRetryable(eq(5), any(Instant.class))).thenReturn(List.of(
                record(failing), record(succeeding)
        ));
        doThrow(new RuntimeException("unexpected"))
                .when(publicationService).retryPublication(failing, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        scheduler.retryPendingPublications();

        verify(publicationService).retryPublication(failing, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        verify(publicationService).retryPublication(succeeding, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
    }

    private static ResearchDatasetRevisionPublicationRecord record(UUID revisionId) {
        return new ResearchDatasetRevisionPublicationRecord(
                revisionId, ResearchDatasetRevisionEventType.REVISION_PUBLISHED,
                ResearchDatasetRevisionPublicationStatus.FAILED, 1, "broker unavailable", Instant.now(), Instant.now()
        );
    }
}
