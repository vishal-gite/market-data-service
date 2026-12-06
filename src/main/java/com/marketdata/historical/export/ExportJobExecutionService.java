package com.marketdata.historical.export;

import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import com.marketdata.historical.query.RevisionSnapshotResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/**
 * Executes a submitted {@link ExportJob} asynchronously (via {@code AsyncConfig}'s existing
 * {@code virtualThreadExecutor} — no new async wiring needed): resolves the revision's scope
 * and pinned snapshot id (reusing {@link RevisionSnapshotResolver}, the same correctness
 * guarantee Batch 5.5's query API relies on), invokes {@link ParquetExportClient}, and records
 * the terminal outcome.
 */
@Service
public class ExportJobExecutionService {

    private static final Logger log = LoggerFactory.getLogger(ExportJobExecutionService.class);

    private final ExportJobService exportJobService;
    private final RevisionSnapshotResolver snapshotResolver;
    private final ParquetExportClient exportClient;
    private final HistoricalProcessingMetrics metrics;
    private final int maxRows;
    private final long presignExpiryMinutes;

    public ExportJobExecutionService(
            ExportJobService exportJobService,
            RevisionSnapshotResolver snapshotResolver,
            ParquetExportClient exportClient,
            HistoricalProcessingMetrics metrics,
            @Value("${marketdata.historical.export.max-rows:1000000}") int maxRows,
            @Value("${marketdata.historical.export.presign-expiry-minutes:60}") long presignExpiryMinutes
    ) {
        this.exportJobService = exportJobService;
        this.snapshotResolver = snapshotResolver;
        this.exportClient = exportClient;
        this.metrics = metrics;
        this.maxRows = maxRows;
        this.presignExpiryMinutes = presignExpiryMinutes;
    }

    @Async
    public void executeAsync(UUID jobId) {
        if (!exportJobService.tryStartRunning(jobId)) {
            log.info("ExportJobExecutionService: job {} was already RUNNING/terminal; skipping duplicate execution", jobId);
            return;
        }
        long startNanos = System.nanoTime();
        ExportJob job = exportJobService.findById(jobId)
                .orElseThrow(() -> new IllegalStateException("export_jobs row vanished after markRunning: " + jobId));
        try {
            RevisionSnapshotResolver.Resolution resolution = snapshotResolver.resolve(
                    job.researchDatasetId(), job.researchDatasetRevisionId(), job.canonicalInstrumentId(),
                    job.timeframe(), job.fromTime(), job.toTime());

            if (resolution.isEmpty()) {
                log.info("ExportJobExecutionService: job {} has an empty revision scope; completing with zero rows.", jobId);
                exportJobService.complete(jobId, null, resolution.pinnedSnapshotId(), 0, 0, false, null, null);
                metrics.recordExportCompleted(System.nanoTime() - startNanos, 0);
                return;
            }

            String objectKey = "exports/" + jobId + ".parquet";
            ParquetExportOutcome outcome = exportClient.export(
                    job.canonicalInstrumentId().toString(), job.timeframe(), job.fromTime(), job.toTime(),
                    resolution.pinnedSnapshotId(), maxRows, objectKey);

            if (resolution.pinnedSnapshotId() != null && outcome.resolvedSnapshotId() != null
                    && !resolution.pinnedSnapshotId().equals(outcome.resolvedSnapshotId())) {
                throw new ParquetExportFailedException(
                        "Parquet export writer did not honor the pinned snapshot id (requested="
                                + resolution.pinnedSnapshotId() + ", resolved=" + outcome.resolvedSnapshotId() + ")");
            }

            Instant expiresAt = outcome.objectKey() == null ? null
                    : Instant.now().plus(presignExpiryMinutes, ChronoUnit.MINUTES);
            exportJobService.complete(jobId, outcome.objectKey(), outcome.resolvedSnapshotId(),
                    outcome.rowCount(), outcome.sizeBytes(), outcome.truncated(), outcome.presignedUrl(), expiresAt);
            metrics.recordExportCompleted(System.nanoTime() - startNanos, outcome.rowCount());
        } catch (RuntimeException e) {
            log.error("ExportJobExecutionService: job {} failed: {}", jobId, e.getMessage(), e);
            exportJobService.fail(jobId, e.getMessage());
            metrics.recordExportFailed(System.nanoTime() - startNanos);
        }
    }
}

