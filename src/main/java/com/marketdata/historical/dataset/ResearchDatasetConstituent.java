package com.marketdata.historical.dataset;

import java.time.LocalDate;
import java.util.UUID;

/**
 * A single persisted (instrument, timeframe, trading-date) availability row within a published
 * {@link ResearchDatasetRevision}. See
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md} section 5.
 *
 * @param supersededByJobId when a within-revision dedup conflict occurred (two contributing
 *                           jobs targeted the same key), the id of the losing job whose
 *                           contribution was superseded by {@code sourceJobId}'s; {@code null}
 *                           when no conflict occurred. Purely an audit pointer — the row's own
 *                           values always come from the winning ({@code sourceJobId}) contribution.
 */
public record ResearchDatasetConstituent(
        long id,
        UUID researchDatasetRevisionId,
        long instrumentToken,
        UUID canonicalInstrumentId,
        String timeframe,
        LocalDate tradingDate,
        ConstituentAvailabilityStatus availabilityStatus,
        UUID sourceJobId,
        UUID supersededByJobId,
        int recordCount
) {
}
