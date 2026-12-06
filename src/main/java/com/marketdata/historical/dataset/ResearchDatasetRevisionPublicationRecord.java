package com.marketdata.historical.dataset;

import java.time.Instant;
import java.util.UUID;

public record ResearchDatasetRevisionPublicationRecord(
        UUID researchDatasetRevisionId,
        ResearchDatasetRevisionEventType eventType,
        ResearchDatasetRevisionPublicationStatus status,
        int attemptCount,
        String lastError,
        Instant createdAt,
        Instant updatedAt
) {
}
