package com.marketdata.historical.manifest;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.ArchivePublicationCounts;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatasetManifestEventFactoryTest {

    @Test
    void completeManifestEmitsBothJobCompletedAndDatasetReady() {
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.COMPLETE,
                MissingDataEvaluationStatus.EVALUATED, null);

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(2, events.size());
        assertTrue(events.stream().anyMatch(e -> e.eventType() == DatasetManifestEventType.JOB_COMPLETED));
        assertTrue(events.stream().anyMatch(e -> e.eventType() == DatasetManifestEventType.DATASET_READY));
        events.forEach(e -> {
            assertEquals(manifest.datasetId(), e.datasetId());
            assertEquals(manifest.jobId(), e.jobId());
            assertEquals(manifest, e.manifest());
        });
    }

    @Test
    void completeManifestWithAllConfirmedArchivePublicationStillEmitsDatasetReady() {
        // Task 1.6: a tracked, fully-confirmed archive publication must not block readiness.
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.COMPLETE,
                MissingDataEvaluationStatus.EVALUATED, new ArchivePublicationCounts(10, 10, 0));

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(2, events.size());
        assertTrue(events.stream().anyMatch(e -> e.eventType() == DatasetManifestEventType.DATASET_READY));
    }

    @Test
    void completeManifestWithUnconfirmedArchivePublicationWithholdsDatasetReady() {
        // Task 1.6: completenessStatus == COMPLETE only proves TimescaleDB persistence; a known
        // unconfirmed archive-topic send must withhold DATASET_READY, not JOB_COMPLETED.
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.COMPLETE,
                MissingDataEvaluationStatus.EVALUATED, new ArchivePublicationCounts(10, 9, 1));

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void completeManifestWithUnavailableMissingDataEvaluationWithholdsDatasetReady() {
        // Task 1.6: DATASET_READY must not be emitted when the quality/gap evaluation never
        // actually ran -- "no missing data" cannot be asserted from an UNAVAILABLE status.
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.COMPLETE,
                MissingDataEvaluationStatus.UNAVAILABLE, new ArchivePublicationCounts(10, 10, 0));

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void completeManifestWithUntrackedArchivePublicationStillEmitsDatasetReady() {
        // A null archivePublicationCounts (tracker not wired in this deployment) is an absence
        // of visibility, not evidence of a problem -- it must not withhold DATASET_READY.
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.COMPLETE,
                MissingDataEvaluationStatus.EVALUATED, null);

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(2, events.size());
        assertTrue(events.stream().anyMatch(e -> e.eventType() == DatasetManifestEventType.DATASET_READY));
    }

    @Test
    void partialManifestEmitsOnlyJobCompleted() {
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.PARTIAL,
                MissingDataEvaluationStatus.EVALUATED, null);

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void failedManifestEmitsOnlyJobFailed() {
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.FAILED,
                MissingDataEvaluationStatus.EVALUATED, null);

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_FAILED, events.get(0).eventType());
    }

    @Test
    void eventIdIsDeterministicAcrossRepeatedPublicationAttemptsForTheSameLogicalOutcome() {
        DatasetManifest first = manifest(DatasetCompletenessStatus.COMPLETE,
                MissingDataEvaluationStatus.EVALUATED, null);
        DatasetManifest retryAttempt = manifest(DatasetCompletenessStatus.COMPLETE,
                MissingDataEvaluationStatus.EVALUATED, null);

        List<DatasetManifestEvent> firstEvents = DatasetManifestEventFactory.eventsFor(first);
        List<DatasetManifestEvent> retryEvents = DatasetManifestEventFactory.eventsFor(retryAttempt);

        assertEquals(firstEvents.get(0).eventId(), retryEvents.get(0).eventId());
        assertEquals(firstEvents.get(1).eventId(), retryEvents.get(1).eventId());
        assertTrue(!firstEvents.get(0).eventId().equals(firstEvents.get(1).eventId()));
    }

    private static DatasetManifest manifest(
            DatasetCompletenessStatus status,
            MissingDataEvaluationStatus missingDataEvaluationStatus,
            ArchivePublicationCounts archivePublicationCounts
    ) {
        UUID jobId = UUID.randomUUID();
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        return new DatasetManifest(
                DatasetManifest.datasetIdFor(256265L, HistoricalInterval.MINUTE, from, to),
                1,
                DatasetManifest.CURRENT_SCHEMA_VERSION,
                jobId,
                256265L,
                "NIFTY",
                false,
                MarketSegment.NSE_EQUITY,
                "KITE",
                null,
                HistoricalInterval.MINUTE,
                from,
                to,
                10,
                0,
                0,
                1000L,
                status,
                missingDataEvaluationStatus,
                List.of(),
                from,
                Instant.now(),
                archivePublicationCounts
        );
    }
}

