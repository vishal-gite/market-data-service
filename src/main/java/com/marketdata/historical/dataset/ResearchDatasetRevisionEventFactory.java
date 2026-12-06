package com.marketdata.historical.dataset;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/**
 * Builds the {@link ResearchDatasetRevisionEvent} for a given {@link ResearchDatasetRevision}
 * and {@link ResearchDatasetRevisionEventType}, with a deterministic {@code eventId} (derived
 * from {@code (researchDatasetId, revisionNumber, eventType)}, matching the proven
 * {@code DatasetManifestEventFactory} pattern) so repeated publication attempts for the same
 * logical outcome are consumer-deduplicable on retry/replay.
 */
public final class ResearchDatasetRevisionEventFactory {

    private ResearchDatasetRevisionEventFactory() {
    }

    public static ResearchDatasetRevisionEvent eventFor(ResearchDatasetRevision revision,
            ResearchDatasetRevisionEventType eventType) {
        UUID eventId = UUID.nameUUIDFromBytes(
                (revision.researchDatasetId() + "|" + revision.revisionNumber() + "|" + eventType)
                        .getBytes(StandardCharsets.UTF_8)
        );
        return new ResearchDatasetRevisionEvent(
                eventId,
                eventType,
                revision.researchDatasetId(),
                revision.revisionNumber(),
                revision.datasetSchemaVersion(),
                revision.completenessStatus(),
                revision.coveredFrom(),
                revision.coveredTo(),
                revision.outputContentHash(),
                Instant.now()
        );
    }
}
