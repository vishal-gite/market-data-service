package com.marketdata.historical.manifest;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.historical.coverage.CoverageStatus;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.ArchivePublicationCounts;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Covers {@link DatasetManifestEventFactory}'s {@code DATASET_READY} gating, including the Part
 * 1 residual remediation (item 2) tightening: missing archive tracking, unresolved canonical
 * mapping, incomplete coverage and unknown Iceberg commit status must each independently
 * withhold {@code DATASET_READY}, not just an explicitly-unconfirmed archive send.
 */
class DatasetManifestEventFactoryTest {

    @Test
    void fullyReadyManifestEmitsBothJobCompletedAndDatasetReady() {
        DatasetManifest manifest = readyManifest();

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
    void completeManifestWithUnconfirmedArchivePublicationWithholdsDatasetReady() {
        // Task 1.6: completenessStatus == COMPLETE only proves TimescaleDB persistence; a known
        // unconfirmed archive-topic send must withhold DATASET_READY, not JOB_COMPLETED.
        DatasetManifest manifest = readyManifestBuilder()
                .archivePublicationCounts(new ArchivePublicationCounts(10, 9, 1))
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void completeManifestWithUnavailableMissingDataEvaluationWithholdsDatasetReady() {
        // Task 1.6: DATASET_READY must not be emitted when the quality/gap evaluation never
        // actually ran -- "no missing data" cannot be asserted from an UNAVAILABLE status.
        DatasetManifest manifest = readyManifestBuilder()
                .missingDataEvaluationStatus(MissingDataEvaluationStatus.UNAVAILABLE)
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void completeManifestWithUntrackedArchivePublicationWithholdsDatasetReady() {
        // Part 1 residual remediation (item 2): a null archivePublicationCounts (tracker not
        // wired in this deployment) is no longer treated as "no evidence of a problem" -- missing
        // archive tracking must not qualify a dataset as READY.
        DatasetManifest manifest = readyManifestBuilder()
                .archivePublicationCounts(null)
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void completeManifestWithUnresolvedCanonicalInstrumentIdWithholdsDatasetReady() {
        // Part 1 residual remediation (item 2): an unresolved manifest-level canonical identity
        // must not qualify a dataset as READY, even if every other condition is satisfied.
        DatasetManifest manifest = readyManifestBuilder()
                .canonicalInstrumentId(null)
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void completeManifestWithIncompleteCoverageWithholdsDatasetReady() {
        // Part 1 residual remediation (item 2): a non-empty missingDataSummary means coverage is
        // known to be incomplete, even though evaluation itself ran -- must withhold READY.
        DatasetManifest manifest = readyManifestBuilder()
                .missingDataSummary(List.of(new DatasetManifestGap(
                        LocalDate.parse("2025-01-01"), CoverageStatus.MISSING, 0, 375)))
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void completeManifestWithUnknownIcebergCommitStatusWithholdsDatasetReady() {
        // Part 1 residual remediation (item 3 / KI-41): Kafka archive delivery is not proof the
        // data-lake Iceberg table actually committed the rows; UNKNOWN must not qualify as READY.
        DatasetManifest manifest = readyManifestBuilder()
                .icebergArchiveCommitStatus(IcebergArchiveCommitStatus.UNKNOWN)
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void completeManifestWithNotCommittedIcebergStatusWithholdsDatasetReady() {
        DatasetManifest manifest = readyManifestBuilder()
                .icebergArchiveCommitStatus(IcebergArchiveCommitStatus.NOT_COMMITTED)
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void partialManifestEmitsOnlyJobCompleted() {
        DatasetManifest manifest = readyManifestBuilder()
                .completenessStatus(DatasetCompletenessStatus.PARTIAL)
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_COMPLETED, events.get(0).eventType());
    }

    @Test
    void failedManifestEmitsOnlyJobFailed() {
        DatasetManifest manifest = readyManifestBuilder()
                .completenessStatus(DatasetCompletenessStatus.FAILED)
                .build();

        List<DatasetManifestEvent> events = DatasetManifestEventFactory.eventsFor(manifest);

        assertEquals(1, events.size());
        assertEquals(DatasetManifestEventType.JOB_FAILED, events.get(0).eventType());
    }

    @Test
    void eventIdIsDeterministicAcrossRepeatedPublicationAttemptsForTheSameLogicalOutcome() {
        DatasetManifest first = readyManifest();
        DatasetManifest retryAttempt = readyManifestBuilder().jobId(first.jobId()).build();

        List<DatasetManifestEvent> firstEvents = DatasetManifestEventFactory.eventsFor(first);
        List<DatasetManifestEvent> retryEvents = DatasetManifestEventFactory.eventsFor(retryAttempt);

        assertEquals(firstEvents.get(0).eventId(), retryEvents.get(0).eventId());
        assertEquals(firstEvents.get(1).eventId(), retryEvents.get(1).eventId());
        assertTrue(!firstEvents.get(0).eventId().equals(firstEvents.get(1).eventId()));
    }

    private static DatasetManifest readyManifest() {
        return readyManifestBuilder().build();
    }

    /** A manifest satisfying every DATASET_READY gating condition; tests flip exactly one field. */
    private static ManifestBuilder readyManifestBuilder() {
        return new ManifestBuilder();
    }

    private static final class ManifestBuilder {
        private UUID jobId = UUID.randomUUID();
        private DatasetCompletenessStatus completenessStatus = DatasetCompletenessStatus.COMPLETE;
        private MissingDataEvaluationStatus missingDataEvaluationStatus = MissingDataEvaluationStatus.EVALUATED;
        private List<DatasetManifestGap> missingDataSummary = List.of();
        private ArchivePublicationCounts archivePublicationCounts = new ArchivePublicationCounts(10, 10, 0);
        private UUID canonicalInstrumentId = UUID.randomUUID();
        private IcebergArchiveCommitStatus icebergArchiveCommitStatus = IcebergArchiveCommitStatus.COMMITTED;

        ManifestBuilder jobId(UUID jobId) {
            this.jobId = jobId;
            return this;
        }

        ManifestBuilder completenessStatus(DatasetCompletenessStatus completenessStatus) {
            this.completenessStatus = completenessStatus;
            return this;
        }

        ManifestBuilder missingDataEvaluationStatus(MissingDataEvaluationStatus missingDataEvaluationStatus) {
            this.missingDataEvaluationStatus = missingDataEvaluationStatus;
            return this;
        }

        ManifestBuilder missingDataSummary(List<DatasetManifestGap> missingDataSummary) {
            this.missingDataSummary = missingDataSummary;
            return this;
        }

        ManifestBuilder archivePublicationCounts(ArchivePublicationCounts archivePublicationCounts) {
            this.archivePublicationCounts = archivePublicationCounts;
            return this;
        }

        ManifestBuilder canonicalInstrumentId(UUID canonicalInstrumentId) {
            this.canonicalInstrumentId = canonicalInstrumentId;
            return this;
        }

        ManifestBuilder icebergArchiveCommitStatus(IcebergArchiveCommitStatus icebergArchiveCommitStatus) {
            this.icebergArchiveCommitStatus = icebergArchiveCommitStatus;
            return this;
        }

        DatasetManifest build() {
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
                    canonicalInstrumentId,
                    HistoricalInterval.MINUTE,
                    from,
                    to,
                    10,
                    0,
                    0,
                    1000L,
                    completenessStatus,
                    missingDataEvaluationStatus,
                    missingDataSummary,
                    from,
                    Instant.now(),
                    archivePublicationCounts,
                    icebergArchiveCommitStatus
            );
        }
    }
}
