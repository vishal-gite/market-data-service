package com.marketdata.historical.backfill;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.chunk.HistoricalDateChunker;
import com.marketdata.historical.client.HistoricalDataProvider;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

@Component
public class BackfillTaskCoordinator {

    private static final Logger log = LoggerFactory.getLogger(BackfillTaskCoordinator.class);

    private final HistoricalDateChunker chunker;
    private final HistoricalDataProvider historicalClient;
    private final HistoricalBackfillRepository repository;
    private final ExecutorService executor;
    private final Set<UUID> activeJobs = ConcurrentHashMap.newKeySet();
    private final Semaphore outstandingJobSlots;
    private final int retryAttempts;

    public BackfillTaskCoordinator(
            HistoricalDateChunker chunker,
            HistoricalDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            ApplicationProperties properties
    ) {
        this.chunker = chunker;
        this.historicalClient = historicalClient;
        this.repository = repository;
        int maxConcurrentRequests = properties.historical().backfill().maxConcurrentRequests();
        this.retryAttempts = properties.historical().backfill().retryAttempts();
        this.executor = Executors.newFixedThreadPool(maxConcurrentRequests);
        this.outstandingJobSlots = new Semaphore(
                maxConcurrentRequests + properties.historical().backfill().batchSize()
        );
    }

    public UUID submitJob(
            long instrumentToken,
            String symbol,
            Instant from,
            Instant to,
            HistoricalInterval interval,
            boolean isDerivative
    ) {
        if (instrumentToken <= 0) {
            throw new IllegalArgumentException("instrumentToken must be positive");
        }
        List<HistoricalChunkWindow> chunks = chunker.partitionIntoChunks(from, to, interval);
        UUID jobId = UUID.randomUUID();
        Instant now = Instant.now();

        BackfillJobProgress initialJob = new BackfillJobProgress(
                jobId,
                instrumentToken,
                symbol,
                isDerivative,
                interval,
                from,
                to,
                chunks.size(),
                0,
                0L,
                BackfillJobState.SUBMITTED,
                null,
                now,
                now
        );

        acquireJobSlot();
        try {
            repository.createJob(initialJob);
        } catch (RuntimeException e) {
            outstandingJobSlots.release();
            throw e;
        }
        log.info("Backfill job submitted: {} for token {} ({} chunks)", jobId, instrumentToken, chunks.size());
        schedule(initialJob, chunks, isDerivative);
        return jobId;
    }

    public boolean resumeJob(UUID jobId) {
        BackfillJobProgress job = repository.findJobById(jobId).orElse(null);
        if (job == null || !activeJobs.add(jobId)) {
            return false;
        }
        if (job.state() == BackfillJobState.COMPLETED || job.state() == BackfillJobState.CANCELLED) {
            activeJobs.remove(jobId);
            return false;
        }
        try {
            List<HistoricalChunkWindow> chunks = chunker.partitionIntoChunks(job.startTime(), job.endTime(), job.interval());
            repository.updateJobProgress(jobId, 0, 0, BackfillJobState.IN_PROGRESS, null);
            acquireJobSlot();
            execute(job, chunks, job.derivative());
            return true;
        } catch (RuntimeException e) {
            activeJobs.remove(jobId);
            throw e;
        }
    }

    public boolean isRunning(UUID jobId) {
        return activeJobs.contains(jobId);
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
    }

    private void schedule(BackfillJobProgress job, List<HistoricalChunkWindow> chunks, boolean isDerivative) {
        if (!activeJobs.add(job.jobId())) {
            outstandingJobSlots.release();
            throw new IllegalStateException("Backfill job is already active: " + job.jobId());
        }
        execute(job, chunks, isDerivative);
    }

    private void execute(BackfillJobProgress job, List<HistoricalChunkWindow> chunks, boolean isDerivative) {
        try {
            executor.submit(() -> {
                try {
                    new BackfillWorker(job, chunks, historicalClient, repository, isDerivative, retryAttempts).run();
                } catch (RuntimeException e) {
                    log.error("Backfill job {} terminated unexpectedly", job.jobId(), e);
                    repository.updateJobProgress(job.jobId(), 0, 0, BackfillJobState.FAILED, e.getMessage());
                } finally {
                    activeJobs.remove(job.jobId());
                    outstandingJobSlots.release();
                }
            });
        } catch (RuntimeException e) {
            activeJobs.remove(job.jobId());
            outstandingJobSlots.release();
            throw e;
        }
    }

    private void acquireJobSlot() {
        try {
            outstandingJobSlots.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while applying historical backfill queue backpressure", e);
        }
    }
}
