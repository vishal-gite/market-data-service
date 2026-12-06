package com.marketdata.historical.dataset;

import java.time.Instant;
import java.util.UUID;

/**
 * One immutable (once {@link RevisionStatus#PUBLISHED}) published content revision of a
 * {@link ResearchDataset} scope. See
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md} sections 2-4.
 */
public record ResearchDatasetRevision(
        UUID id,
        UUID researchDatasetId,
        int revisionNumber,
        int datasetSchemaVersion,
        Instant coveredFrom,
        Instant coveredTo,
        RevisionCompletenessStatus completenessStatus,
        String outputContentHash,
        RevisionStatus status,
        UUID producedByJobId,
        Instant createdAt,
        Instant publishedAt
) {
}
