package com.marketdata.historical.dataset;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Persistence for {@code research_dataset_revisions}. See
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 2.
 */
public interface ResearchDatasetRevisionRepository {

    ResearchDatasetRevision insertPublished(UUID researchDatasetId, int revisionNumber, int datasetSchemaVersion,
            Instant coveredFrom, Instant coveredTo, RevisionCompletenessStatus completenessStatus,
            String outputContentHash, UUID producedByJobId);

    Optional<ResearchDatasetRevision> findLatestPublished(UUID researchDatasetId);

    Optional<ResearchDatasetRevision> findById(UUID revisionId);

    List<ResearchDatasetRevision> findAllByDataset(UUID researchDatasetId);

    /** The single permitted post-publish mutation: PUBLISHED -> SUPERSEDED. */
    void markSuperseded(UUID revisionId);
}
