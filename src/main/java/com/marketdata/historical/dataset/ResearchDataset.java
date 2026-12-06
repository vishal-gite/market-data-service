package com.marketdata.historical.dataset;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * A durable research dataset <b>scope</b>: an instrument selection, timeframe set and provider
 * scope, independent of any single generation run. Does not carry data content or a covered
 * date range itself — see {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md}
 * section 2.
 *
 * @param latestRevisionNumber maintained transactionally alongside revision inserts; gives an
 *                             O(1) "what's current" lookup without a correlated subquery.
 */
public record ResearchDataset(
        UUID id,
        String datasetKey,
        Map<String, Object> instrumentScope,
        List<String> timeframeSet,
        String providerScope,
        Instant createdAt,
        int latestRevisionNumber
) {
}
