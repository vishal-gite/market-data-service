package com.marketdata.historical.dataset;

import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

/**
 * Reliable (durable-outbox-backed) Kafka publication of research-dataset-revision events, per
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 7.1/7.3. Mirrors
 * {@code DatasetManifestService#publishReliably}/{@code retryPublication} exactly: logical
 * publication identity is {@code (researchDatasetRevisionId, eventType)}, duplicate attempts for
 * an already-{@code PUBLISHED} row are skipped, never throws, and leaves a durable {@code
 * PENDING}/{@code FAILED} row for {@link ResearchDatasetRevisionPublicationRecoveryScheduler} to
 * retry after a crash or Kafka outage.
 */
@Service
public class ResearchDatasetRevisionPublicationService {

    private static final Logger log = LoggerFactory.getLogger(ResearchDatasetRevisionPublicationService.class);
    private static final String METRIC_PUBLICATION_TYPE = "research-dataset-revision";

    private final ResearchDatasetRevisionRepository revisionRepository;
    private final KafkaResearchDatasetRevisionEventPublisher eventPublisher;
    private final ResearchDatasetRevisionPublicationRepository publicationRepository;
    private final HistoricalProcessingMetrics metrics;

    public ResearchDatasetRevisionPublicationService(
            ResearchDatasetRevisionRepository revisionRepository,
            KafkaResearchDatasetRevisionEventPublisher eventPublisher,
            ResearchDatasetRevisionPublicationRepository publicationRepository,
            HistoricalProcessingMetrics metrics
    ) {
        this.revisionRepository = revisionRepository;
        this.eventPublisher = eventPublisher;
        this.publicationRepository = publicationRepository;
        this.metrics = metrics;
    }

    /** Never throws; logs and returns on any failure so a publication problem can never affect the caller. */
    public void publishReliably(UUID researchDatasetRevisionId, ResearchDatasetRevisionEventType eventType) {
        Optional<ResearchDatasetRevision> revision = revisionRepository.findById(researchDatasetRevisionId);
        if (revision.isEmpty()) {
            log.warn("Skipping research dataset revision publication for {} (eventType={}): revision no longer exists.",
                    researchDatasetRevisionId, eventType);
            return;
        }
        publishReliably(revision.get(), eventType);
    }

    private void publishReliably(ResearchDatasetRevision revision, ResearchDatasetRevisionEventType eventType) {
        UUID revisionId = revision.id();
        Optional<ResearchDatasetRevisionPublicationRecord> existing = publicationRepository.find(revisionId, eventType);
        if (existing.isPresent() && existing.get().status() == ResearchDatasetRevisionPublicationStatus.PUBLISHED) {
            log.info("Skipping duplicate research dataset revision publication for revision {} (eventType={}): "
                    + "already published (attempt {}).", revisionId, eventType, existing.get().attemptCount());
            return;
        }

        publicationRepository.recordAttempt(revisionId, eventType);
        ResearchDatasetRevisionEvent event = ResearchDatasetRevisionEventFactory.eventFor(revision, eventType);
        CompletableFuture<Void> future;
        try {
            future = eventPublisher.publish(event);
        } catch (RuntimeException e) {
            publicationRepository.markFailed(revisionId, eventType, e.getMessage());
            metrics.recordPublicationOutcome(METRIC_PUBLICATION_TYPE, false);
            log.error("Research dataset revision publication failed synchronously for revision {} (eventType={})",
                    revisionId, eventType, e);
            return;
        }
        future.whenComplete((ignored, ex) -> {
            try {
                if (ex == null) {
                    publicationRepository.markPublished(revisionId, eventType);
                    metrics.recordPublicationOutcome(METRIC_PUBLICATION_TYPE, true);
                    log.info("Research dataset revision publication confirmed for revision {} (eventType={})",
                            revisionId, eventType);
                } else {
                    publicationRepository.markFailed(revisionId, eventType, ex.getMessage());
                    metrics.recordPublicationOutcome(METRIC_PUBLICATION_TYPE, false);
                    log.error("Research dataset revision publication failed for revision {} (eventType={}); "
                            + "left PENDING for the recovery scheduler.", revisionId, eventType, ex);
                }
            } catch (RuntimeException recordingFailure) {
                log.error("Failed to record research dataset revision publication outcome for revision {} "
                        + "(eventType={}); the recovery scheduler will re-evaluate this row.",
                        revisionId, eventType, recordingFailure);
            }
        });
    }

    /** Used only by {@link ResearchDatasetRevisionPublicationRecoveryScheduler}. */
    void retryPublication(UUID researchDatasetRevisionId, ResearchDatasetRevisionEventType eventType) {
        publishReliably(researchDatasetRevisionId, eventType);
    }

    List<ResearchDatasetRevisionPublicationRecord> findRetryable(int maxAttempts, Instant olderThan) {
        return publicationRepository.findRetryable(maxAttempts, olderThan);
    }
}
