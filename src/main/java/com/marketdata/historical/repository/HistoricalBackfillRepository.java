package com.marketdata.historical.repository;

import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.model.HistoricalCoverage;
import com.marketdata.candle.model.TimeFrame;

import java.time.Instant;
import java.util.Collection;
import java.util.Optional;
import java.util.UUID;

public interface HistoricalBackfillRepository {
    void createJob(BackfillJobProgress job);
    void updateJobProgress(UUID jobId, int completedChunksIncrement, long candlesPersistedIncrement, BackfillJobState state, String errorMessage);
    void reconcileJobProgress(UUID jobId, BackfillJobState state, String errorMessage);
    Optional<BackfillJobProgress> findJobById(UUID jobId);
    java.util.List<BackfillJobProgress> findResumableJobs();
    java.util.List<HistoricalChunkWindow> findSuccessfulChunks(UUID jobId);
    HistoricalCoverage findCoverage(long instrumentToken, Instant from, Instant to, TimeFrame timeFrame);
    java.util.List<BackfillChunkFailure> findFailedChunks(UUID jobId);
    void recordChunkAudit(UUID chunkId, UUID jobId, long token, Instant from, Instant to, int count, long durationMs, String status, String failureReason);
    void batchUpsertHistoricalCandles(Collection<HistoricalCandleRecord> candles);

    /**
     * R1.10: atomic variant of {@link #batchUpsertHistoricalCandles} that additionally records
     * durable archival intent for every candle in the SAME database transaction as the candle
     * persistence itself. The default implementation (for any non-JDBC implementor/test double
     * that does not override it) simply delegates to {@link #batchUpsertHistoricalCandles},
     * preserving prior behavior exactly -- no archival intent is recorded, matching what would
     * have happened before this method existed.
     */
    default void batchUpsertHistoricalCandlesWithArchiveIntent(
            Collection<HistoricalCandleRecord> candles, UUID sourceJobId, UUID sourceChunkId) {
        batchUpsertHistoricalCandles(candles);
    }

    /**
     * Atomically transitions a job to {@code CANCELLED} unless it is already in a
     * terminal state ({@code COMPLETED} or {@code CANCELLED}).
     *
     * @return {@code true} if the job was transitioned by this call, {@code false} if
     *         it was already terminal (and therefore left unchanged).
     */
    boolean cancelJob(UUID jobId);

    /**
     * Task 1.6: records that an archive-topic publish was actually attempted (mapping
     * resolved, event constructed and {@code kafkaTemplate.send()} invoked) for a persisted
     * candle belonging to this job. A no-op if {@code jobId} does not reference a real
     * {@code historical_backfill_jobs} row (e.g. a live-path pseudo job id).
     */
    void incrementArchivePublishAttempted(UUID jobId);

    /** Records that the Kafka broker actually acknowledged a previously-attempted archive-topic send. */
    void incrementArchivePublishConfirmed(UUID jobId);

    /**
     * Records that a previously-attempted archive-topic send failed (whether or not the
     * disk-spool fallback also succeeded) -- not yet known to have reached the archive topic.
     */
    void incrementArchivePublishUnconfirmed(UUID jobId);

    /**
     * @return the job's current archive-publication counters, or empty if the job does not
     *          exist (never fabricated as all-zero).
     */
    Optional<ArchivePublicationCounts> findArchivePublicationCounts(UUID jobId);
}