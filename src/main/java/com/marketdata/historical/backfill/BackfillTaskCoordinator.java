package com.marketdata.historical.backfill;

import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.historical.chunk.HistoricalDateChunker;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService;
import com.marketdata.historical.manifest.DatasetManifestService;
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
    private final HistoricalMarketDataProvider historicalClient;
    private final HistoricalBackfillRepository repository;
    private final TradingDayCalculator tradingDayCalculator;
    private final HistoricalArchiveEventPublisher archivePublisher;
    private final HistoricalCoverageGapDetectionService coverageService;
    private final DatasetManifestService datasetManifestService;
    private final ExecutorService executor;
    private final Set<UUID> activeJobs = ConcurrentHashMap.newKeySet();
    private final Set<UUID> cancellationRequested = ConcurrentHashMap.newKeySet();
    private final Semaphore outstandingJobSlots;
    private final int retryAttempts;

    /**
     * Phase 4.3 reliability fix: no longer takes {@code KafkaDatasetManifestEventPublisher}
     * directly — {@link DatasetManifestService} now owns Kafka publication internally via
     * {@code publishReliably}, so this coordinator only needs to pass it through to {@link
     * BackfillWorker}.
     */
    public BackfillTaskCoordinator(
            HistoricalDateChunker chunker,
            HistoricalMarketDataProvider historicalClient,
            HistoricalBackfillRepository repository,
            TradingDayCalculator tradingDayCalculator,
            HistoricalArchiveEventPublisher archivePublisher,
            HistoricalCoverageGapDetectionService coverageService,
            DatasetManifestService datasetManifestService,
            ApplicationProperties properties
    ) {
        this.chunker = chunker;
        this.historicalClient = historicalClient;
        this.repository = repository;
        this.tradingDayCalculator = tradingDayCalculator;
        this.archivePublisher = archivePublisher;
        this.coverageService = coverageService;
        this.datasetManifestService = datasetManifestService;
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
                now,
                historicalClient.providerName().name()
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
        // R1.04 fix: a historical job's provider is captured once, at submission time
        // (see historicalClient.providerName() in submitJob), and must never be silently
        // recalculated from whichever historical-provider bean happens to be active in
        // configuration when the job is later resumed/recovered -- the active provider can
        // change (e.g. across an application restart with a different
        // marketdata.provider.historical-selection) after the job was created. Pre-V31 job
        // records with no persisted provider (job.provider() == null) cannot be verified and
        // are resumed as before rather than inventing provenance; every job created since V31
        // always has a non-null value (set in submitJob below) and is enforced here.
        String persistedProvider = job.provider();
        String activeProvider = historicalClient.providerName().name();
        if (persistedProvider != null && !persistedProvider.isBlank() && !persistedProvider.equalsIgnoreCase(activeProvider)) {
            String message = "Historical job " + jobId + " was submitted against provider '" + persistedProvider
                    + "' but the currently active historical provider is '" + activeProvider
                    + "' -- refusing to resume with a different provider to avoid silently contaminating this "
                    + "job's dataset with another provider's data. Restore '" + persistedProvider
                    + "' as the active historical provider (and its entitlement/credentials) before resuming.";
            log.error(message);
            repository.updateJobProgress(jobId, 0, 0, BackfillJobState.PARTIALLY_FAILED, message);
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

    /**
     * Requests cancellation of a backfill job. If the job is currently executing, the
     * running {@link BackfillWorker} observes the request between chunks and persists
     * {@code CANCELLED} itself. If the job is not currently executing (e.g. it is only
     * {@code SUBMITTED}, {@code PARTIALLY_FAILED}, or already finished), the terminal
     * state transition is applied immediately and atomically in the repository.
     *
     * @return {@code true} if the job was running and a cancellation was requested, or
     *         if an inactive, non-terminal job was transitioned to {@code CANCELLED}
     *         directly; {@code false} if the job was already in a terminal state.
     */
    public boolean cancelJob(UUID jobId) {
        if (activeJobs.contains(jobId)) {
            cancellationRequested.add(jobId);
            log.info("Cancellation requested for running backfill job {}", jobId);
            return true;
        }
        return repository.cancelJob(jobId);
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
                    new BackfillWorker(job, chunks, historicalClient, repository, isDerivative, retryAttempts,
                            () -> cancellationRequested.contains(job.jobId()), tradingDayCalculator, archivePublisher,
                            coverageService, datasetManifestService, null).run();
                } catch (RuntimeException e) {
                    log.error("Backfill job {} terminated unexpectedly", job.jobId(), e);
                    repository.updateJobProgress(job.jobId(), 0, 0, BackfillJobState.FAILED, e.getMessage());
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
            throw new IllegalStateException("Interrupted while applying historical backfill queue backpressure", e);
        }
    }
}
