package com.marketdata.recovery.reconciliation;

import java.time.Instant;

/**
 * E1: a single point-in-time read of the existing cross-stage Micrometer counters, plus the
 * derived gaps a {@link PipelineConsistencyReconciliationService} run computed from them.
 *
 * <p>All counts are cumulative totals since process start (standard Micrometer {@code Counter}
 * semantics), not per-window deltas -- comparing two cumulative totals at the same instant is
 * still a valid consistency check (every tick that ever passed quality must eventually be
 * accounted for in exactly one of the downstream counters), it is simply not a
 * "ticks-in-the-last-minute" rate.
 */
public record PipelineConsistencySnapshot(
        Instant observedAt,
        double qualityPassed,
        double qualityQuarantined,
        double qualityDuplicates,
        /* tick-tagged slice only (finding #3) -- see PipelineConsistencyReconciliationService */
        double publishSuccess,
        double publishFailed,
        double publishDropped,
        double persistenceListenerEvents,
        double dbInserted,
        double redisWrites,
        double redisStaleRejected,
        double unexplainedPublishGap,
        double unexplainedDbGap
) {

    /**
     * A tolerance-free gap would constantly false-positive in production: {@code dbInserted} and
     * {@code redisWrites} lag {@code persistenceListenerEvents} because of async batching
     * (ticks sitting in {@code TickBatchBuffer} not yet flushed) and Redis's correct
     * stale-rejection of out-of-order updates. This flags only a gap that is implausibly large
     * relative to total volume, not routine in-flight buffering noise.
     */
    public boolean hasSignificantUnexplainedGap(double relativeTolerance) {
        double totalVolume = Math.max(qualityPassed, 1.0);
        return Math.abs(unexplainedPublishGap) / totalVolume > relativeTolerance
                || Math.abs(unexplainedDbGap) / totalVolume > relativeTolerance;
    }
}
