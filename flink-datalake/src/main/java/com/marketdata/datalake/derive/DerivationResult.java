package com.marketdata.datalake.derive;

import java.util.List;
import java.util.Objects;

/**
 * Outcome of one {@link SessionAwareTimeframeDerivationEngine#derive} invocation: the
 * produced candles plus the counts needed for Phase 5.7 processing-throughput/lineage
 * metrics and for honest "missing/partial candle" reporting (mandate Batch 5.2).
 *
 * @param candles                   output candles, one per non-empty bucket, in ascending
 *                                  {@code bucketStartTime} order. Buckets with zero
 *                                  constituent 1-minute candles are never fabricated --
 *                                  they are simply absent from this list (see {@code
 *                                  missingBucketCount}).
 * @param partialCount              number of {@code candles} entries with {@code
 *                                  partial() == true}.
 * @param missingBucketCount        number of in-session buckets that had zero
 *                                  constituent 1-minute candles and were therefore not
 *                                  emitted at all.
 * @param outOfSessionInputDropped  number of input 1-minute candles whose {@code
 *                                  bucketStartTime} fell outside {@code [sessionStart,
 *                                  sessionEnd)} and were excluded from aggregation.
 */
public record DerivationResult(
        List<DerivedCandle> candles,
        int partialCount,
        int missingBucketCount,
        int outOfSessionInputDropped
) {
    public DerivationResult {
        Objects.requireNonNull(candles, "candles");
        candles = List.copyOf(candles);
    }

    public static DerivationResult empty() {
        return new DerivationResult(List.of(), 0, 0, 0);
    }
}
