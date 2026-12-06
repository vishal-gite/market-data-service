package com.marketdata.historical.dataset;

import java.util.List;
import java.util.UUID;

/**
 * Persistence for {@code research_dataset_constituents}. See
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 3.
 */
public interface ResearchDatasetConstituentRepository {

    void insertAll(UUID researchDatasetRevisionId, List<ConstituentDeduplicator.Winner> dedupedWinners);

    List<ResearchDatasetConstituent> findByRevision(UUID researchDatasetRevisionId);
}
