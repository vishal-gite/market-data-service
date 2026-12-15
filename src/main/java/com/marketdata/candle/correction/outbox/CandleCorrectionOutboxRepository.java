package com.marketdata.candle.correction.outbox;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Durable transactional-outbox persistence for candle corrections (rem-4.1).
 *
 * <p>{@link #insertPending(CandleCorrectionRecord)} must be called from inside the
 * same database transaction that persists the correction itself
 * ({@code CandleCorrectionEngine#handleLateArrivingTick}), so the row exists if and
 * only if the correction was durably committed -- a rollback removes both together,
 * and a crash after commit always leaves a recoverable {@code PENDING} row behind
 * for {@link CandleCorrectionOutboxDispatcher} to find and publish, even if the
 * process never got a chance to attempt the publish at all.</p>
 */
public interface CandleCorrectionOutboxRepository {

    /**
     * Durably records the intent to publish {@code record}. Must run inside the
     * caller's existing transaction (default Spring proxy-based propagation).
     */
    void insertPending(CandleCorrectionRecord record);

    /** Includes the canonical identity of the locked live predecessor in its durable recovery evidence. */
    void insertPending(CandleCorrectionRecord record, UUID canonicalId);

    void insertPending(CandleCorrectionRecord record, UUID canonicalId, String provider);

    void insertFinalized(UUID eventId, CandleBar bar, UUID canonicalId, String provider);

    /**
     * Atomically claims up to {@code limit} not-yet-published rows (oldest first),
     * moving them from {@code PENDING} to {@code DISPATCHING} so a concurrent sweep
     * (e.g. another instance, or an overlapping scheduled run) cannot double-claim
     * the same row. Uses {@code FOR UPDATE SKIP LOCKED} for safe concurrent claiming.
     */
    List<CandleCorrectionOutboxEntry> claimBatch(int limit);

    /**
     * Attempts to claim exactly one row by id for the AFTER_COMMIT "fast path"
     * nudge. Returns empty if the row is missing or was already claimed/published
     * by someone else (e.g. a concurrent scheduled sweep) -- that is not an error,
     * it just means this particular dispatch attempt has nothing to do.
     */
    Optional<CandleCorrectionOutboxEntry> claimById(UUID correctionId);

    /** Marks a successfully published row as terminal; never claimed again. */
    void markPublished(UUID correctionId);

    /**
     * Records a failed dispatch attempt. Reverts to {@code PENDING} for retry by the
     * next sweep unless {@code attemptCount + 1 >= maxAttempts}, in which case the
     * row is marked terminal {@code FAILED} (kept for operator visibility via
     * metrics/queries -- never silently dropped).
     */
    void markFailed(UUID correctionId, String error, int maxAttempts);
}
