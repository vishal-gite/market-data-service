package com.marketdata.historical.dataset;

import java.util.UUID;

/**
 * Internal Spring application event requesting reliable Kafka publication of a research dataset
 * revision outcome. Published (possibly twice — once for the new revision, once for the
 * superseded prior revision) from within {@link ResearchDatasetRevisionService#publishRevision}'s
 * transaction, but only acted on after that transaction commits — see
 * {@link ResearchDatasetRevisionPublicationEventListener}, which is registered with
 * {@code @TransactionalEventListener(phase = AFTER_COMMIT)} so a publication is never attempted
 * for a revision whose own commit could still roll back.
 */
public record ResearchDatasetRevisionPublicationRequested(
        UUID researchDatasetRevisionId,
        ResearchDatasetRevisionEventType eventType
) {
}
