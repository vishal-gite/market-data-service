package com.marketdata.historical.dataset;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Reacts to {@link ResearchDatasetRevisionPublicationRequested} only after the originating
 * {@code ResearchDatasetRevisionService#publishRevision} transaction has actually committed
 * ({@link TransactionPhase#AFTER_COMMIT}), so a publication is never attempted for a revision
 * whose own insert could still be rolled back — this is the durable-intent-first, nudge-after-
 * commit pattern, not the unreliable fire-and-forget-inside-the-transaction anti-pattern the
 * mandate calls out for rem-4.1.
 */
@Component
public class ResearchDatasetRevisionPublicationEventListener {

    private static final Logger log = LoggerFactory.getLogger(ResearchDatasetRevisionPublicationEventListener.class);

    private final ResearchDatasetRevisionPublicationService publicationService;

    public ResearchDatasetRevisionPublicationEventListener(ResearchDatasetRevisionPublicationService publicationService) {
        this.publicationService = publicationService;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onPublicationRequested(ResearchDatasetRevisionPublicationRequested event) {
        try {
            publicationService.publishReliably(event.researchDatasetRevisionId(), event.eventType());
        } catch (RuntimeException e) {
            // publishReliably already catches and logs internally; this guard only protects the
            // listener dispatch itself, consistent with the recovery-scheduler's equivalent guard.
            log.error("Unexpected error publishing research dataset revision event for revision {} (eventType={}): {}",
                    event.researchDatasetRevisionId(), event.eventType(), e.getMessage(), e);
        }
    }
}
