package com.marketdata.historical.manifest;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.historical.model.HistoricalInterval;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatasetManifestEventFactoryTest {

    @Test
    void completeManifestEmitsBothJobCompletedAndDatasetReady() {
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.COMPLETE);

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
    void partialManifestEmitsOnlyJobCompleted() {
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.PARTIAL);

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void failedManifestEmitsOnlyJobFailed() {
        DatasetManifest manifest = manifest(DatasetCompletenessStatus.FAILED);

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_FAILED, events.get(0).eventType());
    }

    @Test
    void eventIdIsDeterministicAcrossRepeatedPublicationAttemptsForTheSameLogicalOutcome() {
        DatasetManifest first = manifest(DatasetCompletenessStatus.COMPLETE);
        DatasetManifest retryAttempt = manifest(DatasetCompletenessStatus.COMPLETE);

        List<DatasetManifestEvent> firstEvents = DatasetManifestEventFactory.eventsFor(first);
        List<DatasetManifestEvent> retryEvents = DatasetManifestEventFactory.eventsFor(retryAttempt);

        assertEquals(firstEvents.get(0).eventId(), retryEvents.get(0).eventId());
        assertEquals(firstEvents.get(1).eventId(), retryEvents.get(1).eventId());
        assertTrue(!firstEvents.get(0).eventId().equals(firstEvents.get(1).eventId()));
    }

    private static DatasetManifest manifest(DatasetCompletenessStatus status) {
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
                MissingDataEvaluationStatus.EVALUATED,
                List.of(),
                from,
                Instant.now()
        );
    }
}
