package com.marketdata.historical.rollingoption;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.chunk.HistoricalDateChunker;
import com.marketdata.historical.dhan.DhanRollingOptionClient;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalChunkWindow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;

/**
 * Mirrors {@code BackfillTaskCoordinator}'s submission/resume/cancel/bounded-concurrency pattern
 * (Batch 4 / Task 2.2) for rolling-option ingestion jobs. Reuses {@code HistoricalDateChunker}
 * and {@code historical.backfill.*} concurrency/retry configuration directly, per the mandate's
 * "reuse existing chunking and concurrency mechanisms" instruction -- a job's N strike
 * selections are fanned out into N independently executed {@link RollingOptionIngestionWorker}
 * instances within the SAME shared bounded thread pool and SAME outstanding-job backpressure
 * semaphore used by exact-contract backfill, so the two workloads compete fairly for the same
 * provider request budget rather than each getting their own unbounded pool.
 */
@Component
public class RollingOptionIngestionCoordinator {

    private static final Logger log = LoggerFactory.getLogger(RollingOptionIngestionCoordinator.class);
    private static final ZoneId MARKET_ZONE = ZoneId.of("Asia/Kolkata");

    private final HistoricalDateChunker chunker;
    private final DhanRollingOptionClient client;
    private final RollingOptionIngestionRepository repository;
    private final RollingOptionOutboxDispatcher dispatcher;
    private final ExecutorService executor;
    /**
     * A separate, unbounded supervisory pool for the one task-per-job that fans out strike
     * workers onto {@link #executor} and blocks on their results: using {@code executor} itself
     * for this supervisory task would deadlock when {@code maxConcurrentRequests == 1} (the
     * supervisor would occupy the only worker thread and could never observe its own
     * sub-tasks complete). Supervisory tasks do no provider I/O themselves, so leaving this
     * pool unbounded does not bypass the provider request-rate bound enforced by {@code
     * DhanRequestRateLimiter} and {@link #executor}'s own size.
     */
    private final ExecutorService supervisorExecutor = Executors.newCachedThreadPool();
    private final Set<UUID> activeJobs = ConcurrentHashMap.newKeySet();
    private final Set<UUID> cancellationRequested = ConcurrentHashMap.newKeySet();
    private final Semaphore outstandingJobSlots;
    private final int retryAttempts;

    @Autowired
    public RollingOptionIngestionCoordinator(
            HistoricalDateChunker chunker,
            Optional<DhanRollingOptionClient> client,
            RollingOptionIngestionRepository repository,
            RollingOptionOutboxDispatcher dispatcher,
            ApplicationProperties properties
    ) {
        this.chunker = chunker;
        this.client = client.orElse(null);
        this.repository = repository;
        this.dispatcher = dispatcher;
        int maxConcurrentRequests = properties.historical().backfill().maxConcurrentRequests();
        this.retryAttempts = properties.historical().backfill().retryAttempts();
        this.executor = Executors.newFixedThreadPool(maxConcurrentRequests);
        this.outstandingJobSlots = new Semaphore(
                maxConcurrentRequests + properties.historical().backfill().batchSize());
    }

    public UUID submitJob(RollingOptionIngestionRequest request) {
        if (client == null) {
            throw new IllegalStateException(
                    "Dhan rolling-option ingestion is disabled (marketdata.provider.dhan.rolling-option-enabled=false)");
        }
        // HistoricalInterval here is used only for this chunker's debug-log label (chunk-window
        // sizing itself depends only on historical.backfill.maxChunkDays, not interval duration)
        // -- rolling-option intervals ({1,5,15,25,60} minutes) don't all map onto
        // HistoricalInterval's exact-contract granularities (e.g. 25-minute has no equivalent),
        // so MINUTE is used as a harmless placeholder rather than fabricating a false mapping.
        List<HistoricalChunkWindow> dateChunks = chunker.partitionIntoChunks(
                request.fromDate().atStartOfDay(MARKET_ZONE).toInstant(),
                request.toDate().plusDays(1).atStartOfDay(MARKET_ZONE).toInstant(),
                com.marketdata.historical.model.HistoricalInterval.MINUTE);

        UUID jobId = UUID.randomUUID();
        Instant now = Instant.now();
        RollingOptionIngestionJob job = new RollingOptionIngestionJob(
                jobId, "DHAN", request.underlyingSecurityId(), request.exchangeSegment(), request.instrumentType(),
                request.expiryFlag(), request.expiryCode(), request.strikeSelections(), request.optionType(),
                request.intervalMinutes(), request.requiredFields(), request.fromDate(), request.toDate(),
                dateChunks.size() * request.strikeSelections().size(), 0, 0L, BackfillJobState.SUBMITTED, null,
                now, now);

        acquireJobSlot();
        try {
            repository.createJob(job);
        } catch (RuntimeException e) {
            outstandingJobSlots.release();
            throw e;
        }
        log.info("Rolling-option ingestion job submitted: {} for underlying {} ({} strikes x {} date chunks)",
                jobId, request.underlyingSecurityId(), request.strikeSelections().size(), dateChunks.size());
        schedule(job, dateChunks);
        return jobId;
    }

    public boolean resumeJob(UUID jobId) {
        RollingOptionIngestionJob job = repository.findJobById(jobId).orElse(null);
        if (job == null || !activeJobs.add(jobId)) {
            return false;
        }
        if (job.state() == BackfillJobState.COMPLETED || job.state() == BackfillJobState.CANCELLED) {
            activeJobs.remove(jobId);
            return false;
        }
        try {
            List<HistoricalChunkWindow> dateChunks = chunker.partitionIntoChunks(
                    job.startDate().atStartOfDay(MARKET_ZONE).toInstant(),
                    job.endDate().plusDays(1).atStartOfDay(MARKET_ZONE).toInstant(),
                    com.marketdata.historical.model.HistoricalInterval.MINUTE);
            repository.reconcileJobProgress(jobId, BackfillJobState.IN_PROGRESS, null);
            acquireJobSlot();
            execute(job, dateChunks);
            return true;
        } catch (RuntimeException e) {
            activeJobs.remove(jobId);
            throw e;
        }
    }

    public boolean isRunning(UUID jobId) {
        return activeJobs.contains(jobId);
    }

    public boolean cancelJob(UUID jobId) {
        if (activeJobs.contains(jobId)) {
            cancellationRequested.add(jobId);
            log.info("Cancellation requested for running rolling-option ingestion job {}", jobId);
            return true;
        }
        return repository.cancelJob(jobId);
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
        supervisorExecutor.shutdown();
    }

    private void schedule(RollingOptionIngestionJob job, List<HistoricalChunkWindow> dateChunks) {
        if (!activeJobs.add(job.jobId())) {
            outstandingJobSlots.release();
            throw new IllegalStateException("Rolling-option ingestion job is already active: " + job.jobId());
        }
        execute(job, dateChunks);
    }

    private void execute(RollingOptionIngestionJob job, List<HistoricalChunkWindow> dateChunks) {
        try {
            supervisorExecutor.submit(() -> {
                try {
                    List<Future<RollingOptionIngestionWorker.Result>> futures = new ArrayList<>();
                    for (String strike : job.strikeSelections()) {
                        RollingOptionIngestionWorker worker = new RollingOptionIngestionWorker(
                                job, strike, dateChunks, client, repository, dispatcher, retryAttempts,
                                () -> cancellationRequested.contains(job.jobId()));
                        futures.add(executor.submit(worker));
                    }
                    boolean anyCancelled = false;
                    int totalFailedChunks = 0;
                    for (Future<RollingOptionIngestionWorker.Result> future : futures) {
                        RollingOptionIngestionWorker.Result result = future.get();
                        anyCancelled = anyCancelled || result.cancelled();
                        totalFailedChunks += result.failedChunks();
                    }
                    BackfillJobState finalState = anyCancelled
                            ? BackfillJobState.CANCELLED
                            : totalFailedChunks == 0 ? BackfillJobState.COMPLETED : BackfillJobState.PARTIALLY_FAILED;
                    repository.reconcileJobProgress(job.jobId(), finalState,
                            totalFailedChunks == 0 ? null : totalFailedChunks + " rolling-option chunk(s) failed");
                    log.info("Rolling-option ingestion job {} finished with state {}", job.jobId(), finalState);
                } catch (Exception e) {
                    log.error("Rolling-option ingestion job {} terminated unexpectedly", job.jobId(), e);
                    repository.reconcileJobProgress(job.jobId(), BackfillJobState.FAILED, e.getMessage());
                } finally {
                    activeJobs.remove(job.jobId());
                    cancellationRequested.remove(job.jobId());
                    outstandingJobSlots.release();
                }
            });
        } catch (RuntimeException e) {
            activeJobs.remove(job.jobId());
            cancellationRequested.remove(job.jobId());
            outstandingJobSlots.release();
            throw e;
        }
    }

    private void acquireJobSlot() {
        try {
            outstandingJobSlots.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while applying rolling-option ingestion queue backpressure", e);
        }
    }
}
