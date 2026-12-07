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
    private final HistoricalArchiveOutboxRepository outboxRepository;

    public HistoricalArchivePublicationTracker(HistoricalBackfillRepository repository) {
        this(repository, null);
    }

    /**
     * Full constructor additionally accepting the Batch 2 (R1.14) outbox repository, whose
     * distinct-logical-identity counts are authoritative and preferred over the legacy
     * attempt-counter columns below (which double-count every retry as a fresh "attempt" and
     * never re-confirm a replayed record). {@code null} is accepted (every pre-existing
     * constructor/test above) and simply falls back to the legacy counters, preserving prior
     * behavior exactly.
     */
    @org.springframework.beans.factory.annotation.Autowired
    public HistoricalArchivePublicationTracker(
            HistoricalBackfillRepository repository,
            HistoricalArchiveOutboxRepository outboxRepository
    ) {
        this.repository = repository;
        this.outboxRepository = outboxRepository;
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

    /**
     * @return the job's current counters, or empty if unavailable (never fabricated).
     *
     * <p>R1.14: prefers {@link HistoricalArchiveOutboxRepository#countsForJob}'s accurate,
     * distinct-logical-identity accounting over the legacy attempt-counter columns whenever
     * the outbox has any row for this job; falls back to the legacy columns only for a
     * pre-migration job that predates the outbox table entirely.</p>
     */
    public Optional<ArchivePublicationCounts> findCounts(UUID jobId) {
        if (outboxRepository != null) {
            try {
                Optional<ArchivePublicationCounts> outboxCounts = outboxRepository.countsForJob(jobId);
                if (outboxCounts.isPresent()) {
                    return outboxCounts;
                }
            } catch (RuntimeException e) {
                log.warn("Failed to read outbox-based archive-publication counts for job {}: {}", jobId, e.getMessage(), e);
            }
        }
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
