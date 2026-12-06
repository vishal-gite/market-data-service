package com.marketdata.historical.dataset;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Persistence for {@code stale_candle_partitions}. See
 * {@code docs/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md} Part 2.
 */
public interface StaleCandlePartitionRepository {

    /**
     * Idempotent, generation-aware upsert on the stable (instrumentToken, tradingDate,
     * timeframe) identity.
     *
     * <p>{@code correctionEventId} is the stable idempotency key of the incoming correction
     * event. (rem-4.5) Deduplication is checked against the <b>entire durable history</b> of
     * correction event ids previously seen for this key (the
     * {@code stale_candle_partition_correction_events} ledger) -- not merely the single
     * most-recently-recorded one -- so a non-consecutive redelivery (e.g. events A, B, A in that
     * order) is correctly recognized as a duplicate-of-A on the third delivery, not misread as a
     * genuinely new correction merely because the most recent event happened to be B in between.
     * If {@code correctionEventId} has been seen before (at any point in this key's history),
     * this call is a complete no-op (no counters change, no generation bump, no status change).
     * If it is genuinely new (including the first time a row is created), {@code
     * correction_count} and {@code generation} are both incremented and
     * {@code last_correction_event_id} is updated, regardless of current status — including
     * while {@code REPROCESSING}, so an in-flight job can detect, at completion time, that a
     * newer correction arrived after it captured its generation. If the row is
     * {@code RECONCILED} or {@code PENDING_REPROCESS}, status is (re)set to
     * {@code PENDING_REPROCESS}; if it is {@code REPROCESSING}, status is left untouched (the
     * in-flight job owns the transition out of REPROCESSING).
     *
     * @param correctionEventId must not be null/blank — required for duplicate-vs-new detection.
     */
    void upsertMarkStale(long instrumentToken, LocalDate tradingDate, String timeframe, String correctionEventId);

    /**
     * Claims a {@code PENDING_REPROCESS} row for reprocessing, capturing the generation value
     * at claim time into {@code claimed_generation}.
     *
     * @return the captured generation if this call claimed the row, empty if it was not
     *         currently {@code PENDING_REPROCESS} (already claimed by another concurrent
     *         attempt, or in some other state).
     */
    Optional<Long> transitionToReprocessing(long instrumentToken, LocalDate tradingDate, String timeframe);

    /**
     * Completes reprocessing, but only if no newer correction arrived since the generation this
     * job captured at claim time — i.e. {@code generation} still equals
     * {@code expectedGeneration}.
     *
     * @return {@code true} if the row was transitioned from REPROCESSING to RECONCILED;
     *         {@code false} if it was not REPROCESSING, or a newer correction advanced the
     *         generation past what this job captured (in which case the row is left
     *         REPROCESSING — callers must call {@link #abandonReprocessing} to release it back
     *         to PENDING_REPROCESS for a fresh reprocessing attempt).
     */
    boolean markReconciled(long instrumentToken, LocalDate tradingDate, String timeframe, long expectedGeneration,
            UUID reconciledByJobId);

    /**
     * Unconditionally releases a {@code REPROCESSING} row back to {@code PENDING_REPROCESS},
     * without regard to generation. Used both (a) after {@link #markReconciled} fails because a
     * newer correction advanced the generation mid-flight, and (b) for recovery after a
     * processing attempt fails/crashes before calling {@link #markReconciled} at all.
     *
     * @return {@code true} if a REPROCESSING row was released; {@code false} if the row was not
     *         currently REPROCESSING (e.g. already released by a concurrent recovery attempt).
     */
    boolean abandonReprocessing(long instrumentToken, LocalDate tradingDate, String timeframe);

    Optional<StaleCandlePartition> find(long instrumentToken, LocalDate tradingDate, String timeframe);

    List<StaleCandlePartition> findByStatus(StalePartitionStatus status);
}
