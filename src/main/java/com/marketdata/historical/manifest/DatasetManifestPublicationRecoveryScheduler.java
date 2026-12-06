package com.marketdata.historical.manifest;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

/**
 * Phase 4.3 reliability fix: recovers dataset-manifest publications left {@code PENDING} or
 * {@code FAILED} after a Kafka outage or an application restart that happened before {@link
 * DatasetManifestService#publishReliably} could confirm delivery.
 *
 * <p>Only {@link DatasetManifestPublicationRepository} rows older than {@code retryDelaySeconds}
 * are considered, so a publication attempt still genuinely in flight (its Kafka future hasn't
 * completed yet) is never retried concurrently with itself. Rows that have exhausted {@code
 * maxAttempts} are left as a durable, observable {@code FAILED} record rather than retried
 * forever — operators can inspect {@code dataset_manifest_publications} directly, or re-trigger
 * via the manual {@code POST /jobs/{jobId}/manifest/publish} endpoint, which shares the same
 * dedup logic and will simply bump the attempt counter again.
 *
 * <p>This is a no-op (never scheduled to do real work) when {@link DatasetManifestPublicationRepository}
 * is not wired, matching {@link DatasetManifestService#publishReliably} itself being a no-op in
 * that case.
 */
@Component
public class DatasetManifestPublicationRecoveryScheduler {

    private static final Logger log = LoggerFactory.getLogger(DatasetManifestPublicationRecoveryScheduler.class);

    private final DatasetManifestPublicationRepository publicationRepository;
    private final DatasetManifestService datasetManifestService;
    private final int maxAttempts;
    private final long retryDelaySeconds;

    public DatasetManifestPublicationRecoveryScheduler(
            DatasetManifestPublicationRepository publicationRepository,
            DatasetManifestService datasetManifestService,
            @Value("${marketdata.historical.manifest.publication.max-attempts:5}") int maxAttempts,
            @Value("${marketdata.historical.manifest.publication.retry-delay-seconds:300}") long retryDelaySeconds
    ) {
        this.publicationRepository = publicationRepository;
        this.datasetManifestService = datasetManifestService;
        this.maxAttempts = maxAttempts;
        this.retryDelaySeconds = retryDelaySeconds;
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.manifest.publication.sweep-interval-ms:300000}")
    public void retryPendingPublications() {
        if (publicationRepository == null) {
            return;
        }
        Instant olderThan = Instant.now().minus(retryDelaySeconds, ChronoUnit.SECONDS);
        List<DatasetManifestPublicationRecord> retryable = publicationRepository.findRetryable(maxAttempts, olderThan);
        if (retryable.isEmpty()) {
            return;
        }
        log.info("Dataset manifest publication recovery sweep found {} retryable publication(s)", retryable.size());
        for (DatasetManifestPublicationRecord record : retryable) {
            try {
                datasetManifestService.retryPublication(record.jobId());
            } catch (RuntimeException e) {
                // retryPublication/publishReliably already catches and logs internally; this guard
                // only protects the sweep loop itself from aborting early on an unexpected throw.
                log.error("Unexpected error retrying dataset manifest publication for job {}: {}",
                        record.jobId(), e.getMessage(), e);
            }
        }
    }

    /**
     * Part 1 residual remediation (item 2): durable readiness reconciliation. A {@code
     * PUBLISHED}/{@code COMPLETE} logical publication whose {@code DATASET_READY} event was
     * previously withheld (unconfirmed archive publication, unresolved canonical mapping,
     * incomplete coverage, or unknown Iceberg commit status) is never retried by {@link
     * #retryPendingPublications()}, because {@code findRetryable} only selects {@code PENDING}/
     * {@code FAILED} rows -- the row itself reached {@code PUBLISHED} the moment {@code
     * JOB_COMPLETED} was confirmed delivered. This separate sweep re-builds the manifest fresh
     * and re-evaluates it on its own schedule, so a dataset whose blocking condition resolves
     * later (e.g. the archive send confirms, or the Iceberg streaming-archive consumer commits
     * after a short lag) is not permanently stuck at "ingestion complete, readiness unknown".
     */
    @Scheduled(fixedDelayString = "${marketdata.historical.manifest.readiness.sweep-interval-ms:300000}")
    public void reconcileDatasetReadiness() {
        if (publicationRepository == null) {
            return;
        }
        List<DatasetManifestPublicationRecord> awaitingReady = publicationRepository.findPublishedAwaitingDatasetReady();
        if (awaitingReady.isEmpty()) {
            return;
        }
        log.info("Dataset readiness reconciliation sweep found {} publication(s) still awaiting DATASET_READY",
                awaitingReady.size());
        for (DatasetManifestPublicationRecord record : awaitingReady) {
            try {
                datasetManifestService.reconcileDatasetReadiness(record.jobId());
            } catch (RuntimeException e) {
                log.error("Unexpected error reconciling dataset readiness for job {}: {}",
                        record.jobId(), e.getMessage(), e);
            }
        }
    }
}
