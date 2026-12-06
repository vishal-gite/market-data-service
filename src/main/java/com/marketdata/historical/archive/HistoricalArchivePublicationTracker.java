package com.marketdata.historical.archive;

import com.marketdata.historical.repository.ArchivePublicationCounts;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;

/**
 * Task 1.6: records archive-topic (Kafka) publication outcomes per historical-backfill job, so
 * {@code DatasetManifestService} can report what is actually known about archive publication at
 * manifest-build time -- without the backfill hot path ever waiting on it (per
 * {@link HistoricalArchiveEventPublisher}'s Phase 7 mandate: the data-lake pipeline must never
 * synchronously block or fail the backfill job).
 *
 * <p>Callers must only invoke this for {@code sourceJobId} values that reference a real
 * {@code historical_backfill_jobs} row (i.e. {@link HistoricalArchiveRecord#SOURCE_SYSTEM_HISTORICAL_BACKFILL}
 * publishes); the live-path pseudo job ids ({@code LIVE_CORRECTION_PSEUDO_JOB_ID} /
 * {@code LIVE_NORMAL_PSEUDO_JOB_ID}) do not reference a row and must never be passed here.</p>
 *
 * <p>Every method is defensively never-throwing: a tracking failure (e.g. a transient DB issue)
 * must never surface as a backfill or archive-publish failure.</p>
 */
@Component
public class HistoricalArchivePublicationTracker {

    private static final Logger log = LoggerFactory.getLogger(HistoricalArchivePublicationTracker.class);

    private final HistoricalBackfillRepository repository;

    public HistoricalArchivePublicationTracker(HistoricalBackfillRepository repository) {
        this.repository = repository;
    }

    public void recordAttempted(UUID sourceJobId) {
        safely(() -> repository.incrementArchivePublishAttempted(sourceJobId), sourceJobId, "attempted");
    }

    public void recordConfirmed(UUID sourceJobId) {
        safely(() -> repository.incrementArchivePublishConfirmed(sourceJobId), sourceJobId, "confirmed");
    }

    public void recordUnconfirmed(UUID sourceJobId) {
        safely(() -> repository.incrementArchivePublishUnconfirmed(sourceJobId), sourceJobId, "unconfirmed");
    }

    /** @return the job's current counters, or empty if unavailable (never fabricated). */
    public Optional<ArchivePublicationCounts> findCounts(UUID jobId) {
        try {
            return repository.findArchivePublicationCounts(jobId);
        } catch (RuntimeException e) {
            log.warn("Failed to read archive-publication counters for job {}: {}", jobId, e.getMessage(), e);
            return Optional.empty();
        }
    }

    private void safely(Runnable action, UUID sourceJobId, String label) {
        try {
            action.run();
        } catch (RuntimeException e) {
            log.warn("Failed to record archive-publish '{}' counter for job {}: {}", label, sourceJobId, e.getMessage(), e);
        }
    }
}
