package com.marketdata.historical.controller.dto;

import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.RevisionCompletenessStatus;
import com.marketdata.historical.dataset.RevisionStatus;

import java.time.Instant;
import java.util.UUID;

public record ResearchDatasetRevisionResponseDto(
        UUID id,
        UUID researchDatasetId,
        int revisionNumber,
        int datasetSchemaVersion,
        Instant coveredFrom,
        Instant coveredTo,
        RevisionCompletenessStatus completenessStatus,
        String outputContentHash,
        RevisionStatus status,
        UUID producedByJobId,
        Instant createdAt,
        Instant publishedAt
) {
    public static ResearchDatasetRevisionResponseDto from(ResearchDatasetRevision r) {
        return new ResearchDatasetRevisionResponseDto(
                r.id(), r.researchDatasetId(), r.revisionNumber(), r.datasetSchemaVersion(), r.coveredFrom(),
                r.coveredTo(), r.completenessStatus(), r.outputContentHash(), r.status(), r.producedByJobId(),
                r.createdAt(), r.publishedAt());
    }
}
