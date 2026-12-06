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
}
