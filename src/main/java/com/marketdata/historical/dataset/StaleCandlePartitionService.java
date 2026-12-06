package com.marketdata.historical.dataset;

import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Lifecycle management for the {@code stale_candle_partitions} ledger: markStale (idempotent,
 * generation-aware upsert that distinguishes a duplicate correction-event redelivery from a
 * genuinely new correction), beginReprocessing (claims a pending row and captures its
 * generation), reconcile (completes it only if no newer correction arrived since the captured
 * generation, else releases it back for reprocessing), and abandon (failure/crash recovery). See
 * {@code docs/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md} Part 2.
 */
@Service
public class StaleCandlePartitionService {

    private final StaleCandlePartitionRepository repository;

    public StaleCandlePartitionService(StaleCandlePartitionRepository repository) {
        this.repository = repository;
    }

    /**
     * Idempotent: a duplicate correction event (same {@code correctionEventId}) for the same
     * key is safe to re-submit and is a complete no-op. A distinct {@code correctionEventId}
     * always advances the partition's generation, even if a reprocessing job currently holds it.
     */
    public void markStale(long instrumentToken, LocalDate tradingDate, String timeframe, String correctionEventId) {
        repository.upsertMarkStale(instrumentToken, tradingDate, timeframe, correctionEventId);
    }

    /**
     * Claims the row for reprocessing.
     *
     * @return the captured generation if this call claimed the row (it was PENDING_REPROCESS);
     *         empty otherwise (e.g. a concurrent claim already won, or it wasn't pending).
     */
    public Optional<Long> beginReprocessing(long instrumentToken, LocalDate tradingDate, String timeframe) {
        return repository.transitionToReprocessing(instrumentToken, tradingDate, timeframe);
    }

    /** Outcome of a {@link #reconcile} attempt. */
    public enum ReconcileOutcome {
        /** Reconciled: no newer correction arrived since {@code capturedGeneration}. */
        RECONCILED,
        /**
         * A newer, distinct correction arrived while this job was reprocessing; the row has
         * been released back to PENDING_REPROCESS so a fresh attempt can be claimed.
         */
        STALE_RELEASED_FOR_REPROCESS,
        /** The row was not REPROCESSING at all (e.g. already released by another caller). */
        NOT_REPROCESSING
    }

    /**
     * Completes reprocessing for the generation this job captured at claim time via
     * {@link #beginReprocessing}. If a newer correction advanced the generation in the
     * meantime, this call does not mark the row RECONCILED; instead it releases the row back to
     * PENDING_REPROCESS so the newer correction is not lost, and reports
     * {@link ReconcileOutcome#STALE_RELEASED_FOR_REPROCESS}.
     */
    public ReconcileOutcome reconcile(long instrumentToken, LocalDate tradingDate, String timeframe,
            long capturedGeneration, UUID reconciledByJobId) {
        if (repository.markReconciled(instrumentToken, tradingDate, timeframe, capturedGeneration,
                reconciledByJobId)) {
            return ReconcileOutcome.RECONCILED;
        }
        return repository.abandonReprocessing(instrumentToken, tradingDate, timeframe)
                ? ReconcileOutcome.STALE_RELEASED_FOR_REPROCESS
                : ReconcileOutcome.NOT_REPROCESSING;
    }

    /**
     * Explicit failure/crash recovery: releases a REPROCESSING row back to PENDING_REPROCESS
     * without regard to generation, so a failed processing attempt does not leave the partition
     * stuck. Safe to call even if the row is no longer REPROCESSING (idempotent no-op).
     *
     * @return {@code true} if a REPROCESSING row was released.
     */
    public boolean abandonReprocessing(long instrumentToken, LocalDate tradingDate, String timeframe) {
        return repository.abandonReprocessing(instrumentToken, tradingDate, timeframe);
    }

    public Optional<StaleCandlePartition> find(long instrumentToken, LocalDate tradingDate, String timeframe) {
        return repository.find(instrumentToken, tradingDate, timeframe);
    }

    public List<StaleCandlePartition> findPendingReprocess() {
        return repository.findByStatus(StalePartitionStatus.PENDING_REPROCESS);
    }
}
