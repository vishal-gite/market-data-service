package com.marketdata.historical.dataset;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka event payload for the {@code marketdata.historical.research-dataset-revision} topic.
 * Deliberately mirrors {@code DatasetManifestEvent}'s shape/field-naming conventions for
 * consistency, per {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 7.1.
 */
public record ResearchDatasetRevisionEvent(
        UUID eventId,
        ResearchDatasetRevisionEventType eventType,
        UUID researchDatasetId,
        int revisionNumber,
        int datasetSchemaVersion,
        RevisionCompletenessStatus completenessStatus,
        Instant coveredFrom,
        Instant coveredTo,
        String outputContentHash,
        Instant emittedAt
) {
}
