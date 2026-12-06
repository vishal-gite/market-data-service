package com.marketdata.historical.dataset;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Durable store for research-dataset-revision publication outcomes, keyed by the logical
 * identity {@code (researchDatasetRevisionId, eventType)}. Mirrors
 * {@code DatasetManifestPublicationRepository} exactly, per
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 7.1.
 */
public interface ResearchDatasetRevisionPublicationRepository {

    Optional<ResearchDatasetRevisionPublicationRecord> find(UUID researchDatasetRevisionId,
            ResearchDatasetRevisionEventType eventType);

    /**
     * Inserts a new {@code PENDING} row with {@code attemptCount = 1} if none exists yet, or
     * increments {@code attemptCount} and resets to {@code PENDING} if a prior attempt exists
     * and is not already {@code PUBLISHED}. Atomic upsert; never creates a duplicate row.
     */
    void recordAttempt(UUID researchDatasetRevisionId, ResearchDatasetRevisionEventType eventType);

    void markPublished(UUID researchDatasetRevisionId, ResearchDatasetRevisionEventType eventType);

    void markFailed(UUID researchDatasetRevisionId, ResearchDatasetRevisionEventType eventType, String error);

    List<ResearchDatasetRevisionPublicationRecord> findRetryable(int maxAttempts, Instant olderThan);
}
