package com.marketdata.historical.dataset;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Pure-logic unit tests for {@link ConstituentDeduplicator} — no database required. Verifies
 * the overlapping-source-manifest dedup rule from
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md} section 5: at most one row
 * per (instrumentToken, timeframe, tradingDate), latest {@code sourceJobCreatedAt} wins, loser
 * recorded as the audit pointer.
 */
class ConstituentDeduplicatorTest {

    private static final LocalDate DATE = LocalDate.of(2024, 1, 15);

    @Test
    void nonOverlappingContributionsAllPassThroughWithNoSupersededMarker() {
        ConstituentContribution a = contribution(256265, "1m", DATE, Instant.parse("2024-01-16T00:00:00Z"));
        ConstituentContribution b = contribution(260105, "1m", DATE, Instant.parse("2024-01-16T00:00:00Z"));

        List<ConstituentDeduplicator.Winner> result = ConstituentDeduplicator.dedupe(List.of(a, b));

        assertEquals(2, result.size());
        assertNull(result.get(0).supersededJobId());
        assertNull(result.get(1).supersededJobId());
    }

    @Test
    void overlappingContributionsOnSameKeyKeepTheMostRecentlyCreatedJobAsWinner() {
        UUID olderJob = UUID.randomUUID();
        UUID newerJob = UUID.randomUUID();
        ConstituentContribution older = new ConstituentContribution(256265, UUID.randomUUID(), "1m", DATE,
                ConstituentAvailabilityStatus.AVAILABLE, olderJob, Instant.parse("2024-01-16T00:00:00Z"), 375);
        ConstituentContribution newer = new ConstituentContribution(256265, UUID.randomUUID(), "1m", DATE,
                ConstituentAvailabilityStatus.AVAILABLE, newerJob, Instant.parse("2024-01-17T00:00:00Z"), 375);

        List<ConstituentDeduplicator.Winner> result = ConstituentDeduplicator.dedupe(List.of(older, newer));

        assertEquals(1, result.size(), "Overlapping contributions on the same key collapse to a single row");
        assertEquals(newerJob, result.get(0).contribution().sourceJobId());
        assertEquals(olderJob, result.get(0).supersededJobId(), "Loser recorded as the audit pointer");
    }

    @Test
    void overlappingContributionsOrderIndependentResultIsTheSameWinner() {
        UUID olderJob = UUID.randomUUID();
        UUID newerJob = UUID.randomUUID();
        ConstituentContribution older = new ConstituentContribution(256265, UUID.randomUUID(), "1m", DATE,
                ConstituentAvailabilityStatus.AVAILABLE, olderJob, Instant.parse("2024-01-16T00:00:00Z"), 375);
        ConstituentContribution newer = new ConstituentContribution(256265, UUID.randomUUID(), "1m", DATE,
                ConstituentAvailabilityStatus.AVAILABLE, newerJob, Instant.parse("2024-01-17T00:00:00Z"), 375);

        List<ConstituentDeduplicator.Winner> resultA = ConstituentDeduplicator.dedupe(List.of(older, newer));
        List<ConstituentDeduplicator.Winner> resultB = ConstituentDeduplicator.dedupe(List.of(newer, older));

        assertEquals(resultA.get(0).contribution().sourceJobId(), resultB.get(0).contribution().sourceJobId());
    }

    @Test
    void differentTimeframeOrTradingDateIsNotConsideredAnOverlap() {
        ConstituentContribution oneMinute = contribution(256265, "1m", DATE, Instant.parse("2024-01-16T00:00:00Z"));
        ConstituentContribution fiveMinute = contribution(256265, "5m", DATE, Instant.parse("2024-01-16T00:00:00Z"));
        ConstituentContribution nextDay = contribution(256265, "1m", DATE.plusDays(1), Instant.parse("2024-01-16T00:00:00Z"));

        List<ConstituentDeduplicator.Winner> result = ConstituentDeduplicator.dedupe(List.of(oneMinute, fiveMinute, nextDay));

        assertEquals(3, result.size());
    }

    private ConstituentContribution contribution(long instrumentToken, String timeframe, LocalDate date,
            Instant jobCreatedAt) {
        return new ConstituentContribution(instrumentToken, UUID.randomUUID(), timeframe, date,
                ConstituentAvailabilityStatus.AVAILABLE, UUID.randomUUID(), jobCreatedAt, 375);
    }
}
