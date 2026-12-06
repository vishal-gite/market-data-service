package com.marketdata.historical.manifest;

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

/**
 * Phase 4.3 reliability fix: verifies {@link DatasetManifestPublicationRecoveryScheduler}
 * re-attempts retryable rows and tolerates individual-row failures without aborting the sweep.
 */
class DatasetManifestPublicationRecoverySchedulerTest {

    private final DatasetManifestPublicationRepository publicationRepository = mock(DatasetManifestPublicationRepository.class);
    private final DatasetManifestService datasetManifestService = mock(DatasetManifestService.class);
    private final DatasetManifestPublicationRecoveryScheduler scheduler = new DatasetManifestPublicationRecoveryScheduler(
            publicationRepository, datasetManifestService, 5, 300
    );

    @Test
    void retriesEachRetryableRowFoundByTheRepository() {
        UUID jobA = UUID.randomUUID();
        UUID jobB = UUID.randomUUID();
        when(publicationRepository.findRetryable(eq(5), any(Instant.class))).thenReturn(List.of(
                record(jobA), record(jobB)
        ));

        scheduler.retryPendingPublications();

        verify(datasetManifestService).retryPublication(jobA);
        verify(datasetManifestService).retryPublication(jobB);
    }

    @Test
    void doesNothingWhenNoRowsAreRetryable() {
        when(publicationRepository.findRetryable(anyInt(), any(Instant.class))).thenReturn(List.of());

        scheduler.retryPendingPublications();

        verify(datasetManifestService, never()).retryPublication(any());
    }

    @Test
    void continuesSweepingRemainingRowsWhenOneRetryThrowsUnexpectedly() {
        UUID failing = UUID.randomUUID();
        UUID succeeding = UUID.randomUUID();
        when(publicationRepository.findRetryable(eq(5), any(Instant.class))).thenReturn(List.of(
                record(failing), record(succeeding)
        ));
        doThrow(new RuntimeException("unexpected"))
                .when(datasetManifestService).retryPublication(failing);

        scheduler.retryPendingPublications();

        verify(datasetManifestService).retryPublication(failing);
        verify(datasetManifestService).retryPublication(succeeding);
    }

    private static DatasetManifestPublicationRecord record(UUID jobId) {
        return new DatasetManifestPublicationRecord(
                jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-id",
                DatasetManifestPublicationStatus.FAILED, 1, "broker unavailable", Instant.now(), Instant.now(), false
        );
    }

    @Test
    void reconcilesEachPublicationStillAwaitingDatasetReady() {
        UUID jobA = UUID.randomUUID();
        UUID jobB = UUID.randomUUID();
        when(publicationRepository.findPublishedAwaitingDatasetReady()).thenReturn(List.of(
                readyAwaitingRecord(jobA), readyAwaitingRecord(jobB)
        ));

        scheduler.reconcileDatasetReadiness();

        verify(datasetManifestService).reconcileDatasetReadiness(jobA);
        verify(datasetManifestService).reconcileDatasetReadiness(jobB);
    }

    @Test
    void doesNothingWhenNoPublicationsAreAwaitingDatasetReady() {
        when(publicationRepository.findPublishedAwaitingDatasetReady()).thenReturn(List.of());

        scheduler.reconcileDatasetReadiness();

        verify(datasetManifestService, never()).reconcileDatasetReadiness(any());
    }

    @Test
    void continuesReconciliationSweepWhenOneRowThrowsUnexpectedly() {
        UUID failing = UUID.randomUUID();
        UUID succeeding = UUID.randomUUID();
        when(publicationRepository.findPublishedAwaitingDatasetReady()).thenReturn(List.of(
                readyAwaitingRecord(failing), readyAwaitingRecord(succeeding)
        ));
        doThrow(new RuntimeException("unexpected"))
                .when(datasetManifestService).reconcileDatasetReadiness(failing);

        scheduler.reconcileDatasetReadiness();

        verify(datasetManifestService).reconcileDatasetReadiness(failing);
        verify(datasetManifestService).reconcileDatasetReadiness(succeeding);
    }

    private static DatasetManifestPublicationRecord readyAwaitingRecord(UUID jobId) {
        return new DatasetManifestPublicationRecord(
                jobId, 1, DatasetCompletenessStatus.COMPLETE, "dataset-id",
                DatasetManifestPublicationStatus.PUBLISHED, 1, null, Instant.now(), Instant.now(), false
        );
    }
}
