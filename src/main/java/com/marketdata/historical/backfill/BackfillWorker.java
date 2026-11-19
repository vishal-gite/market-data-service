package com.marketdata.historical.backfill;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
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
import java.util.function.BooleanSupplier;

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
    private final BooleanSupplier cancellationRequested;
    private final TradingDayCalculator tradingDayCalculator;
    private final HistoricalArchiveEventPublisher archivePublisher;

    public BackfillWorker(
            BackfillJobProgress job,
            List<HistoricalChunkWindow> chunks,
            HistoricalDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            boolean isOptionOrFuture,
            int retryAttempts
    ) {
        this(job, chunks, historicalClient, repository, isOptionOrFuture, retryAttempts, () -> false, null, null);
    }

    /**
     * Full constructor used in production by {@link BackfillTaskCoordinator}: supports
     * cooperative cancellation (checked between chunks), session-calendar-aware
     * missing-interval detection, and Phase 7 data-lake archive publishing. The
     * shorter constructor above remains available for callers/tests that do not need
     * any of these capabilities.
     */
    public BackfillWorker(
            BackfillJobProgress job,
            List<HistoricalChunkWindow> chunks,
            HistoricalDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            boolean isOptionOrFuture,
            int retryAttempts,
            BooleanSupplier cancellationRequested,
            TradingDayCalculator tradingDayCalculator,
            HistoricalArchiveEventPublisher archivePublisher
    ) {
        this.job = job;
        this.chunks = chunks;
        this.historicalClient = historicalClient;
        this.repository = repository;
        this.isOptionOrFuture = isOptionOrFuture;
        this.retryAttempts = retryAttempts;
        this.cancellationRequested = cancellationRequested == null ? () -> false : cancellationRequested;
        this.tradingDayCalculator = tradingDayCalculator;
        this.archivePublisher = archivePublisher;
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

        boolean cancelled = false;
        for (HistoricalChunkWindow chunk : chunks) {
            if (cancellationRequested.getAsBoolean()) {
                cancelled = true;
                break;
            }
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
                    publishArchiveEvents(completeCandles, chunk);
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

        if (cancelled) {
            repository.reconcileJobProgress(job.jobId(), BackfillJobState.CANCELLED, "Cancelled by operator");
            log.info("Backfill job {} cancelled after {} newly persisted candles", job.jobId(), totalPersisted);
            return;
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

    /**
     * Phase 7: publishes each newly persisted candle to the data-lake archive topic.
     * No-op (not an error) when no publisher is wired, preserving every existing
     * constructor/test call site built before Phase 7. Never allowed to affect the
     * chunk's SUCCESS/FAILED outcome (see {@link HistoricalArchiveEventPublisher}'s
     * own internal defensive catch-all).
     */
    private void publishArchiveEvents(List<HistoricalCandleRecord> candles, HistoricalChunkWindow chunk) {
        if (archivePublisher == null) {
            return;
        }
        for (HistoricalCandleRecord candle : candles) {
            archivePublisher.publishCandle(candle, job.jobId(), chunk.chunkId());
        }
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
                    && Duration.between(previous, candle.bucketStartTime()).compareTo(job.interval().getIntervalDuration()) > 0
                    && isUnexplainedGap(candle.bucketStartTime())) {
                log.warn("Potential missing historical candles for token {} between {} and {}",
                        job.instrumentToken(), previous, candle.bucketStartTime());
            }
            previous = candle.bucketStartTime();
        }
    }

    /**
     * Returns {@code true} when a detected intraday gap is not explainable by the
     * exchange trading calendar (i.e. the candle falls on a genuine trading day), so
     * that weekends/holidays/special sessions don't generate false "missing candle"
     * warnings. When no calendar is wired (e.g. legacy test construction), every gap
     * is reported, preserving prior behavior.
     */
    private boolean isUnexplainedGap(Instant candleTime) {
        if (tradingDayCalculator == null) {
            return true;
        }
        MarketSegment segment = isOptionOrFuture ? MarketSegment.NSE_FNO : MarketSegment.NSE_EQUITY;
        return tradingDayCalculator.isTradingDay(candleTime.atZone(MARKET_ZONE).toLocalDate(), segment);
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
