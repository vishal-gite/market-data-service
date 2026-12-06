package com.marketdata.historical.dataset;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Persistence for {@code research_datasets} (scope identity). See
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 1.
 */
public interface ResearchDatasetRepository {

    /**
     * Idempotently creates the scope row if it does not already exist (keyed on
     * {@code dataset_key}), then returns the (new or existing) row.
     */
    ResearchDataset getOrCreate(String datasetKey, Map<String, Object> instrumentScope,
            List<String> timeframeSet, String providerScope);

    Optional<ResearchDataset> findById(UUID id);

    /**
     * Locks the row ({@code SELECT ... FOR UPDATE}) for the duration of the caller's
     * transaction, to serialize concurrent revision-number allocation for the same dataset.
     */
    ResearchDataset lockForUpdate(UUID id);

    /** Must be called within the same transaction as the {@link #lockForUpdate(UUID)} call. */
    void updateLatestRevisionNumber(UUID id, int newLatestRevisionNumber);

    /**
     * Batch 5.4 discovery/metadata listing API support: page of dataset scopes ordered by
     * creation time (most recent first), newest-first so a stable paging cursor isn't required
     * for the simple page/size convention this module introduces.
     */
    List<ResearchDataset> findAll(int limit, int offset);

    long countAll();
}
