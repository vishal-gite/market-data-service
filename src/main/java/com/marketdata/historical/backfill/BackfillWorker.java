package com.marketdata.historical.backfill;

import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.client.HistoricalDataProvider;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.rateLimit.RateLimitExhaustedException;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.TransientDataAccessException;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class BackfillWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(BackfillWorker.class);
    private static final Duration MAX_RETRY_DELAY = Duration.ofSeconds(30);
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");

    private final BackfillJobProgress job;
    private final List<HistoricalChunkWindow> chunks;
    private final HistoricalDataProvider historicalClient;
    private final HistoricalBackfillRepository repository;
    private final boolean isOptionOrFuture;
    private final int retryAttempts;

    public BackfillWorker(
            BackfillJobProgress job,
            List<HistoricalChunkWindow> chunks,
            HistoricalDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            boolean isOptionOrFuture,
            int retryAttempts
    ) {
        this.job = job;
        this.chunks = chunks;
        this.historicalClient = historicalClient;
        this.repository = repository;
        this.isOptionOrFuture = isOptionOrFuture;
        this.retryAttempts = retryAttempts;
    }

    @Override
    public void run() {
        log.info("Starting backfill worker for job {} with {} windows", job.jobId(), chunks.size());
        repository.reconcileJobProgress(job.jobId(), BackfillJobState.IN_PROGRESS, null);

        Set<String> completedWindows = new HashSet<>();
        for (HistoricalChunkWindow completed : repository.findSuccessfulChunks(job.jobId())) {
            completedWindows.add(windowKey(completed.fromTimestamp(), completed.toTimestamp()));
        }

        int successfulChunks = 0;
        int failedChunks = 0;
        long totalPersisted = 0;

        for (HistoricalChunkWindow chunk : chunks) {
            if (completedWindows.contains(windowKey(chunk.fromTimestamp(), chunk.toTimestamp()))) {
                continue;
            }

            long startNanos = System.nanoTime();
            Exception failure = null;
            List<HistoricalCandleRecord> candles = List.of();

            for (int attempt = 0; attempt <= retryAttempts; attempt++) {
                try {
                    candles = historicalClient.fetchCandles(
                            job.instrumentToken(),
                            chunk.fromTimestamp(),
                            chunk.toTimestamp(),
                            job.interval(),
                            false,
                            isOptionOrFuture
                    );
                    validateChunk(candles, chunk);
                    Instant now = Instant.now();
                    List<HistoricalCandleRecord> completeCandles = candles.stream()
                            .filter(candle -> !candle.bucketEndTime().isAfter(now))
                            .toList();
                    repository.batchUpsertHistoricalCandles(completeCandles);
                    candles = completeCandles;
                    failure = null;
                    break;
                } catch (Exception e) {
                    failure = e;
                    if (!isRetryable(e) || attempt == retryAttempts) {
                        break;
                    }
                    try {
                        Thread.sleep(retryDelay(attempt).toMillis());
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        failure = interrupted;
                        break;
                    }
                }
            }

            long durationMs = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
            if (failure == null) {
                repository.recordChunkAudit(
                        chunk.chunkId(), job.jobId(), job.instrumentToken(),
                        chunk.fromTimestamp(), chunk.toTimestamp(), candles.size(), durationMs, "SUCCESS", null
                );
                repository.reconcileJobProgress(job.jobId(), BackfillJobState.IN_PROGRESS, null);
                successfulChunks++;
                totalPersisted += candles.size();
            } else {
                log.error("Backfill failed for job {} window {} [{} - {}]",
                        job.jobId(), chunk.sequenceIndex(), chunk.fromTimestamp(), chunk.toTimestamp(), failure);
                repository.recordChunkAudit(
                        chunk.chunkId(), job.jobId(), job.instrumentToken(),
                        chunk.fromTimestamp(), chunk.toTimestamp(), 0, durationMs, "FAILED", failure.getMessage()
                );
                repository.reconcileJobProgress(job.jobId(), BackfillJobState.PARTIALLY_FAILED, failure.getMessage());
                failedChunks++;
                if (failure instanceof InterruptedException) {
                    break;
                }
            }
        }

        BackfillJobState finalState = failedChunks == 0
                ? BackfillJobState.COMPLETED
                : successfulChunks > 0 || !completedWindows.isEmpty()
                    ? BackfillJobState.PARTIALLY_FAILED
                    : BackfillJobState.FAILED;
        repository.reconcileJobProgress(job.jobId(), finalState,
                failedChunks == 0 ? null : failedChunks + " historical chunk(s) failed; resume the job to retry");
        log.info("Backfill job {} finished with state {} and {} newly persisted candles",
                job.jobId(), finalState, totalPersisted);
    }

    private void validateChunk(List<HistoricalCandleRecord> candles, HistoricalChunkWindow chunk) {
        Instant previous = null;
        for (HistoricalCandleRecord candle : candles) {
            if (candle.instrumentToken() != job.instrumentToken()
                    || candle.interval() != job.interval()
                    || candle.bucketStartTime().isBefore(chunk.fromTimestamp())
                    || candle.bucketStartTime().isAfter(chunk.toTimestamp())) {
                throw new IllegalArgumentException("Historical API returned a candle outside the requested instrument, interval, or time window");
            }
            if (previous != null && !candle.bucketStartTime().isAfter(previous)) {
                throw new IllegalArgumentException("Historical API returned duplicate or out-of-order candle timestamps");
            }
            if (previous != null
                    && previous.atZone(MARKET_ZONE).toLocalDate()
                    .equals(candle.bucketStartTime().atZone(MARKET_ZONE).toLocalDate())
                    && Duration.between(previous, candle.bucketStartTime()).compareTo(job.interval().getIntervalDuration()) > 0) {
                log.warn("Potential missing historical candles for token {} between {} and {}",
                        job.instrumentToken(), previous, candle.bucketStartTime());
            }
            previous = candle.bucketStartTime();
        }
    }

    private boolean isRetryable(Exception exception) {
        return exception instanceof RateLimitExhaustedException
                || exception instanceof TransientDataAccessException
                || exception instanceof HistoricalClientException historicalException && historicalException.retryable();
    }

    private Duration retryDelay(int attempt) {
        long millis = Math.min(500L << attempt, MAX_RETRY_DELAY.toMillis());
        return Duration.ofMillis(millis);
    }

    private String windowKey(Instant from, Instant to) {
        return from.toEpochMilli() + ":" + to.toEpochMilli();
    }
}
