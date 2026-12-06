package com.marketdata.historical.controller.dto;

import com.marketdata.historical.dataset.ConstituentAvailabilityStatus;
import com.marketdata.historical.dataset.RevisionCompletenessStatus;

import java.util.Map;
import java.util.UUID;

/**
 * Coverage/quality summary for a single {@code ResearchDatasetRevision}: a breakdown of
 * constituent counts by {@link ConstituentAvailabilityStatus}, alongside the revision's own
 * overall {@link RevisionCompletenessStatus}. Derived on read from the persisted constituent
 * rows; not separately stored.
 */
public record ResearchDatasetRevisionCoverageResponseDto(
        UUID revisionId,
        RevisionCompletenessStatus completenessStatus,
        int totalConstituents,
        Map<ConstituentAvailabilityStatus, Long> countsByAvailabilityStatus
) {
}
