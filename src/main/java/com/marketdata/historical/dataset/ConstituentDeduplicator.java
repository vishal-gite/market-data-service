package com.marketdata.historical.dataset;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Deduplicates a list of {@link ConstituentContribution} candidates down to at most one per
 * (instrumentToken, timeframe, tradingDate) key, preventing double-counting when source
 * manifests/jobs overlap. See
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md} section 5.
 *
 * <p>Pure function, no I/O, fully unit-testable without a database.
 */
public final class ConstituentDeduplicator {

    private ConstituentDeduplicator() {
    }

    /**
     * @return the deduplicated winners, each annotated (via {@link Winner#supersededJobId()})
     * with the id of any losing contribution's source job for the same key, or {@code null}
     * if no conflict occurred for that key. Only the most-recent loser is retained when more
     * than two contributions collide on the same key (a documented limitation: the audit
     * pointer is singular, not a full list).
     */
    public static List<Winner> dedupe(List<ConstituentContribution> contributions) {
        Map<Key, List<ConstituentContribution>> grouped = new LinkedHashMap<>();
        for (ConstituentContribution c : contributions) {
            grouped.computeIfAbsent(new Key(c.instrumentToken(), c.timeframe(), c.tradingDate()),
                    k -> new ArrayList<>()).add(c);
        }
        List<Winner> result = new ArrayList<>(grouped.size());
        for (List<ConstituentContribution> group : grouped.values()) {
            if (group.size() == 1) {
                result.add(new Winner(group.get(0), null));
                continue;
            }
            List<ConstituentContribution> sorted = group.stream()
                    .sorted(Comparator.comparing(ConstituentContribution::sourceJobCreatedAt,
                                    Comparator.nullsFirst(Comparator.naturalOrder()))
                            .thenComparing(c -> c.sourceJobId() == null ? "" : c.sourceJobId().toString()))
                    .toList();
            ConstituentContribution winner = sorted.get(sorted.size() - 1);
            ConstituentContribution mostRecentLoser = sorted.get(sorted.size() - 2);
            result.add(new Winner(winner, mostRecentLoser.sourceJobId()));
        }
        return result;
    }

    private record Key(long instrumentToken, String timeframe, java.time.LocalDate tradingDate) {
    }

    /**
     * @param contribution    the winning contribution for this key.
     * @param supersededJobId the losing contribution's source job id, or {@code null} if there
     *                        was no conflict for this key.
     */
    public record Winner(ConstituentContribution contribution, java.util.UUID supersededJobId) {
    }
}
