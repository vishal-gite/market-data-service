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
}