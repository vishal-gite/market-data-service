package com.marketdata.historical.rollingoption;

import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.dhan.DhanRollingOptionClient;
import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;
import com.marketdata.historical.dhan.rollingoption.RollingOptionSeriesRequest;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.rateLimit.RateLimitExhaustedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.TransientDataAccessException;

import java.time.Duration;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;

/**
 * Mirrors {@code BackfillWorker}'s chunk-execution/retry/resume loop (Batch 4 / Task 2.2/2.3)
 * for a single (job, strike selection) combination: each strike selection within a job is
 * executed by its own worker instance so that independent strikes retry/resume independently,
 * per the mandate's "independently tracked, independently resumable series" requirement.
 *
 * <p>Deliberately a {@link Callable} returning a {@link Result} rather than a bare
 * {@link Runnable} setting the job's terminal state itself: when a job fans out across
 * multiple strike selections, each executed by its own worker possibly concurrently, only the
 * single-threaded {@code RollingOptionIngestionCoordinator} that joins every worker's result is
 * allowed to decide and persist the job's final terminal state -- otherwise two workers
 * finishing at different times could race and the last writer could silently overwrite a
 * genuinely failed sibling strike's outcome with a falsely optimistic one (Task 2.3's
 * concurrency-safety requirement).
 */
public class RollingOptionIngestionWorker implements Callable<RollingOptionIngestionWorker.Result> {

    /** @param cancelled whether this strike's execution stopped due to a cancellation request */
    public record Result(String strike, boolean cancelled, int failedChunks) {
    }

    private static final Logger log = LoggerFactory.getLogger(RollingOptionIngestionWorker.class);
    private static final Duration MAX_RETRY_DELAY = Duration.ofSeconds(30);
    private static final int SCHEMA_VERSION = 1;

    private final RollingOptionIngestionJob job;
    private final String strike;
    private final List<HistoricalChunkWindow> chunks;
    private final DhanRollingOptionClient client;
    private final RollingOptionIngestionRepository repository;
    private final RollingOptionOutboxDispatcher dispatcher;
    private final int retryAttempts;
    private final BooleanSupplier cancellationRequested;

    public RollingOptionIngestionWorker(
            RollingOptionIngestionJob job,
            String strike,
            List<HistoricalChunkWindow> chunks,
            DhanRollingOptionClient client,
            RollingOptionIngestionRepository repository,
            RollingOptionOutboxDispatcher dispatcher,
            int retryAttempts,
            BooleanSupplier cancellationRequested
    ) {
        this.job = job;
        this.strike = strike;
        this.chunks = chunks;
        this.client = client;
        this.repository = repository;
        this.dispatcher = dispatcher;
        this.retryAttempts = retryAttempts;
        this.cancellationRequested = cancellationRequested == null ? () -> false : cancellationRequested;
    }

    @Override
    public Result call() {
        UUID rollingSeriesId = RollingOptionIdentity.computeRollingSeriesId(
                job.provider(), job.underlyingSecurityId(), job.exchangeSegment(), job.instrumentType(),
                job.expiryFlag(), job.expiryCode(), strike, job.optionType(), job.intervalMinutes());

        Set<String> completedChunks = new HashSet<>();
        for (RollingOptionChunkTask completed : repository.findSuccessfulChunks(job.jobId(), strike)) {
            completedChunks.add(chunkKey(completed.fromDate(), completed.toDate()));
        }

        boolean cancelled = false;
        int failedChunks = 0;
        for (HistoricalChunkWindow window : chunks) {
            if (cancellationRequested.getAsBoolean()) {
                cancelled = true;
                break;
            }
            LocalDate from = window.fromTimestamp().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate();
            LocalDate to = window.toTimestamp().atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate();
            if (completedChunks.contains(chunkKey(from, to))) {
                continue;
            }

            // Part 5 / A2 fix: chunkId (and therefore the derived outbox logicalEventId) must be
            // keyed by the stable logical series + window identity, not by job.jobId(). Keying by
            // job previously meant that re-ingesting the SAME (strike, window) under a different
            // job -- e.g. a resumed/re-triggered backfill -- produced a brand-new chunk/outbox
            // row for observations that were already durably upserted, creating a duplicate
            // archive event for logically identical data.
            UUID chunkId = UUID.nameUUIDFromBytes(
                    (rollingSeriesId + "|" + from + "|" + to)
                            .getBytes(java.nio.charset.StandardCharsets.UTF_8));

            // Part 5 / A1 fix: rolling_option_observations.source_chunk_id is an immediate
            // (non-deferrable) foreign key to rolling_option_chunk_executions.chunk_id. The parent
            // audit row must exist before batchUpsertObservationsWithArchiveIntent can insert any
            // child observation referencing this chunkId, otherwise a fresh job's first non-empty
            // chunk fails with a FK violation. recordChunkAudit is an upsert keyed by chunk_id, so
            // this placeholder RUNNING row is safely overwritten by the terminal SUCCESS/FAILED
            // call below (including across retry attempts, which reuse the same chunkId).
            repository.recordChunkAudit(chunkId, job.jobId(), strike, job.optionType().name(),
                    from, to, 0, 0L, "RUNNING", null);

            long startNanos = System.nanoTime();
            Exception failure = null;
            List<RollingOptionObservation> observations = List.of();

            for (int attempt = 0; attempt <= retryAttempts; attempt++) {
                try {
                    RollingOptionSeriesRequest request = new RollingOptionSeriesRequest(
                            job.underlyingSecurityId(), job.exchangeSegment(), job.instrumentType(),
                            job.expiryFlag(), job.expiryCode(), strike, job.optionType(),
                            job.requiredFields(), from, to, job.intervalMinutes());
                    observations = client.fetchSeries(request);
                    UUID logicalEventId = repository.batchUpsertObservationsWithArchiveIntent(
                            observations, job.jobId(), chunkId, rollingSeriesId, SCHEMA_VERSION, job.intervalMinutes());
                    if (dispatcher != null) {
                        dispatcher.dispatchNow(logicalEventId);
                    }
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
                repository.recordChunkAudit(chunkId, job.jobId(), strike, job.optionType().name(),
                        from, to, observations.size(), durationMs, "SUCCESS", null);
                repository.reconcileJobProgress(job.jobId(), BackfillJobState.IN_PROGRESS, null);
            } else {
                log.error("Rolling-option ingestion failed for job {} strike {} window [{} - {}]",
                        job.jobId(), strike, from, to, failure);
                repository.recordChunkAudit(chunkId, job.jobId(), strike, job.optionType().name(),
                        from, to, 0, durationMs, "FAILED", failure.getMessage());
                repository.reconcileJobProgress(job.jobId(), BackfillJobState.PARTIALLY_FAILED, failure.getMessage());
                failedChunks++;
                if (failure instanceof InterruptedException) {
                    break;
                }
            }
        }

        // Terminal state for the whole job is decided once, by the coordinator, after every
        // strike's worker has finished -- not here (see this class's javadoc).
        return new Result(strike, cancelled, failedChunks);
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

    private String chunkKey(LocalDate from, LocalDate to) {
        return from + ":" + to;
    }
}
