package com.marketdata.historical.dataset;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Transactional creation of {@link ResearchDatasetRevision} rows: allocates the next
 * {@code revision_number} under a row lock on the parent {@link ResearchDataset}, applies the
 * no-op-refresh rule (content-hash comparison against the latest published revision), dedupes
 * constituent contributions, writes constituents + revision + job completion atomically
 * (lineage-before-completion), and supersedes the prior published revision. See
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md} sections 3, 4 and 6.
 */
@Service
public class ResearchDatasetRevisionService {

    private final ResearchDatasetRepository datasetRepository;
    private final ResearchDatasetRevisionRepository revisionRepository;
    private final ResearchDatasetConstituentRepository constituentRepository;
    private final DatasetProcessingJobRepository jobRepository;
    private final ApplicationEventPublisher eventPublisher;

    public ResearchDatasetRevisionService(
            ResearchDatasetRepository datasetRepository,
            ResearchDatasetRevisionRepository revisionRepository,
            ResearchDatasetConstituentRepository constituentRepository,
            DatasetProcessingJobRepository jobRepository) {
        this(datasetRepository, revisionRepository, constituentRepository, jobRepository, null);
    }

    /**
     * Full constructor additionally accepting the Batch 5.4 {@link ApplicationEventPublisher}
     * used to request reliable Kafka publication of the new/superseded revision once this
     * method's transaction commits (see {@link ResearchDatasetRevisionPublicationEventListener}).
     * Accepting {@code null} (used by the constructor above, and by every pre-5.4 test) simply
     * makes publication a no-op, leaving {@link #publishRevision} itself entirely unaffected.
     */
    @org.springframework.beans.factory.annotation.Autowired
    public ResearchDatasetRevisionService(
            ResearchDatasetRepository datasetRepository,
            ResearchDatasetRevisionRepository revisionRepository,
            ResearchDatasetConstituentRepository constituentRepository,
            DatasetProcessingJobRepository jobRepository,
            ApplicationEventPublisher eventPublisher) {
        this.datasetRepository = datasetRepository;
        this.revisionRepository = revisionRepository;
        this.constituentRepository = constituentRepository;
        this.jobRepository = jobRepository;
        this.eventPublisher = eventPublisher;
    }

    /**
     * Result of a publish attempt: either a new revision was created ({@code created = true}),
     * or the no-op-refresh rule applied and the existing latest published revision was
     * returned unchanged ({@code created = false}).
     */
    public record PublishResult(ResearchDatasetRevision revision, boolean created) {
    }

    /**
     * @param producedByJobId must reference a {@code RUNNING} {@link DatasetProcessingJob};
     *                        this method marks it {@code COMPLETED} in the same transaction as
     *                        the lineage write (or, for a no-op refresh, also still completes
     *                        the job — running the derivation logic again produced no new
     *                        content, which is itself a valid, successful outcome).
     */
    @Transactional
    public PublishResult publishRevision(UUID researchDatasetId, int datasetSchemaVersion, Instant coveredFrom,
            Instant coveredTo, RevisionCompletenessStatus completenessStatus,
            List<ConstituentContribution> contributions, UUID producedByJobId) {
        List<ConstituentDeduplicator.Winner> deduped = ConstituentDeduplicator.dedupe(contributions);
        List<ConstituentContribution> sortedForHash = deduped.stream()
                .map(ConstituentDeduplicator.Winner::contribution)
                .sorted((a, b) -> {
                    int byToken = Long.compare(a.instrumentToken(), b.instrumentToken());
                    if (byToken != 0) return byToken;
                    int byTf = a.timeframe().compareTo(b.timeframe());
                    if (byTf != 0) return byTf;
                    return a.tradingDate().compareTo(b.tradingDate());
                })
                .toList();
        String contentHash = RevisionContentHasher.hash(coveredFrom, coveredTo, completenessStatus, sortedForHash);

        // Row-lock the parent dataset FIRST and hold it for the duration of this transaction.
        // Every concurrent publisher for this dataset serializes on this lock, so everything
        // that depends on "what is currently the latest published revision" — the no-op
        // comparison, the revision-number allocation, and the supersede decision — must be
        // (re)computed only after the lock is acquired. Fetching "latest" before the lock would
        // let a second, concurrently-unblocked transaction act on a stale pre-lock snapshot,
        // allowing two revisions to end up simultaneously PUBLISHED. See
        // DATASET_VERSIONING_AND_LINEAGE.md sections 3-4.
        ResearchDataset locked = datasetRepository.lockForUpdate(researchDatasetId);
        Optional<ResearchDatasetRevision> latest = revisionRepository.findLatestPublished(researchDatasetId);

        // No-op-refresh rule: datasetSchemaVersion is an independent axis from content (schema
        // can change with byte-identical candle data, and vice versa) and must never be
        // silently discarded just because content is unchanged — so it is an explicit
        // additional equality condition alongside the content hash, not folded into it.
        // coveredTo/completenessStatus are deliberately NOT re-checked here: they are already
        // inputs to RevisionContentHasher.hash(...), so contentHash equality already implies
        // their equality; re-checking them separately would be redundant (L3).
        if (latest.isPresent() && latest.get().datasetSchemaVersion() == datasetSchemaVersion
                && latest.get().outputContentHash().equals(contentHash)) {
            markJobCompletedOrFail(producedByJobId);
            return new PublishResult(latest.get(), false);
        }

        int nextRevisionNumber = locked.latestRevisionNumber() + 1;

        ResearchDatasetRevision revision = revisionRepository.insertPublished(researchDatasetId, nextRevisionNumber,
                datasetSchemaVersion, coveredFrom, coveredTo, completenessStatus, contentHash, producedByJobId);
        constituentRepository.insertAll(revision.id(), deduped);
        datasetRepository.updateLatestRevisionNumber(researchDatasetId, nextRevisionNumber);
        latest.ifPresent(prev -> revisionRepository.markSuperseded(prev.id()));
        // Lineage (constituents) is written before the job is marked COMPLETED, in the same
        // transaction, per the lineage-before-completion contract.
        markJobCompletedOrFail(producedByJobId);

        if (eventPublisher != null) {
            // Published from inside this transaction, but only acted on after it commits (see
            // ResearchDatasetRevisionPublicationEventListener, AFTER_COMMIT) — never a fire-and-
            // forget send before the revision/supersede rows are durably committed.
            eventPublisher.publishEvent(new ResearchDatasetRevisionPublicationRequested(
                    revision.id(), ResearchDatasetRevisionEventType.REVISION_PUBLISHED));
            latest.ifPresent(prev -> eventPublisher.publishEvent(new ResearchDatasetRevisionPublicationRequested(
                    prev.id(), ResearchDatasetRevisionEventType.REVISION_SUPERSEDED)));
        }

        return new PublishResult(revision, true);
    }

    /**
     * {@code producedByJobId} must reference a currently {@code RUNNING} job; an invalid,
     * foreign, or already-terminal job id must fail the whole transaction loudly rather than
     * silently leaving the job untouched while a revision is otherwise published.
     */
    private void markJobCompletedOrFail(UUID producedByJobId) {
        if (!jobRepository.markCompleted(producedByJobId)) {
            throw new IllegalStateException(
                    "Cannot publish revision: producedByJobId " + producedByJobId
                            + " does not reference a RUNNING dataset_processing_jobs row");
        }
    }
}
