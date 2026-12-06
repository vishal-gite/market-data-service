package com.marketdata.historical.dataset;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class ResearchDatasetRevisionEventFactoryTest {

    @Test
    void eventIdIsDeterministicAcrossRepeatedPublicationAttemptsForTheSameLogicalOutcome() {
        ResearchDatasetRevision revision = revision(1);

        ResearchDatasetRevisionEvent first = ResearchDatasetRevisionEventFactory.eventFor(
                revision, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        ResearchDatasetRevisionEvent retryAttempt = ResearchDatasetRevisionEventFactory.eventFor(
                revision, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        assertEquals(first.eventId(), retryAttempt.eventId());
    }

    @Test
    void differentEventTypesForTheSameRevisionGetDistinctEventIds() {
        ResearchDatasetRevision revision = revision(1);

        ResearchDatasetRevisionEvent published = ResearchDatasetRevisionEventFactory.eventFor(
                revision, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);
        ResearchDatasetRevisionEvent superseded = ResearchDatasetRevisionEventFactory.eventFor(
                revision, ResearchDatasetRevisionEventType.REVISION_SUPERSEDED);

        assertNotEquals(published.eventId(), superseded.eventId());
    }

    @Test
    void eventCarriesTheRevisionsOwnFields() {
        ResearchDatasetRevision revision = revision(3);

        ResearchDatasetRevisionEvent event = ResearchDatasetRevisionEventFactory.eventFor(
                revision, ResearchDatasetRevisionEventType.REVISION_PUBLISHED);

        assertEquals(revision.researchDatasetId(), event.researchDatasetId());
        assertEquals(revision.revisionNumber(), event.revisionNumber());
        assertEquals(revision.datasetSchemaVersion(), event.datasetSchemaVersion());
        assertEquals(revision.completenessStatus(), event.completenessStatus());
        assertEquals(revision.outputContentHash(), event.outputContentHash());
    }

    private static ResearchDatasetRevision revision(int revisionNumber) {
        Instant from = Instant.parse("2025-01-01T03:45:00Z");
        Instant to = Instant.parse("2025-01-02T10:00:00Z");
        return new ResearchDatasetRevision(
                UUID.randomUUID(), UUID.randomUUID(), revisionNumber, 1, from, to,
                RevisionCompletenessStatus.COMPLETE, "hash-" + revisionNumber, RevisionStatus.PUBLISHED,
                UUID.randomUUID(), from, to);
    }
}
