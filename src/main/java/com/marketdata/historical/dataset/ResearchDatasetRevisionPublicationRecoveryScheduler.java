package com.marketdata.historical.dataset;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

/**
 * Recovers research-dataset-revision publications left {@code PENDING} or {@code FAILED} after
 * a Kafka outage or an application restart, mirroring
 * {@code DatasetManifestPublicationRecoveryScheduler} exactly.
 */
@Component
public class ResearchDatasetRevisionPublicationRecoveryScheduler {

    private static final Logger log = LoggerFactory.getLogger(ResearchDatasetRevisionPublicationRecoveryScheduler.class);

    private final ResearchDatasetRevisionPublicationService publicationService;
    private final int maxAttempts;
    private final long retryDelaySeconds;

    public ResearchDatasetRevisionPublicationRecoveryScheduler(
            ResearchDatasetRevisionPublicationService publicationService,
            @Value("${marketdata.historical.research-dataset-revision.publication.max-attempts:5}") int maxAttempts,
            @Value("${marketdata.historical.research-dataset-revision.publication.retry-delay-seconds:300}") long retryDelaySeconds
    ) {
        this.publicationService = publicationService;
        this.maxAttempts = maxAttempts;
        this.retryDelaySeconds = retryDelaySeconds;
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.research-dataset-revision.publication.sweep-interval-ms:300000}")
    public void retryPendingPublications() {
        Instant olderThan = Instant.now().minus(retryDelaySeconds, ChronoUnit.SECONDS);
        List<ResearchDatasetRevisionPublicationRecord> retryable = publicationService.findRetryable(maxAttempts, olderThan);
        if (retryable.isEmpty()) {
            return;
        }
        log.info("Research dataset revision publication recovery sweep found {} retryable publication(s)",
                retryable.size());
        for (ResearchDatasetRevisionPublicationRecord record : retryable) {
            try {
                publicationService.retryPublication(record.researchDatasetRevisionId(), record.eventType());
            } catch (RuntimeException e) {
                log.error("Unexpected error retrying research dataset revision publication for revision {} "
                        + "(eventType={}): {}", record.researchDatasetRevisionId(), record.eventType(), e.getMessage(), e);
            }
        }
    }
}
