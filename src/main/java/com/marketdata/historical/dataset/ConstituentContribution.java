package com.marketdata.historical.dataset;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/**
 * One candidate contribution towards a {@link ResearchDatasetConstituent} row, as supplied by
 * a processing job before within-revision deduplication (see
 * {@link ConstituentDeduplicator}). Not persisted directly — only the deduplicated winner
 * becomes a {@link ResearchDatasetConstituent} row.
 *
 * @param sourceJobCreatedAt used only to break ties when two contributions target the same
 *                           (instrumentToken, timeframe, tradingDate) key: the most recently
 *                           created job wins. {@code null} sorts as oldest (loses any tie
 *                           against a non-null value).
 */
public record ConstituentContribution(
        long instrumentToken,
        UUID canonicalInstrumentId,
        String timeframe,
        LocalDate tradingDate,
        ConstituentAvailabilityStatus availabilityStatus,
        UUID sourceJobId,
        Instant sourceJobCreatedAt,
        int recordCount
) {
}
