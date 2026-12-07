package com.marketdata.historical.query;

import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobRepository;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.dataset.ResearchDatasetConstituentRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.dataset.RevisionStatus;
import com.marketdata.historical.derivation.IcebergSnapshotInspectorClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Shared "resolve a revision's matching constituents and their pinned Iceberg snapshot id"
 * logic, extracted out of {@link HistoricalDatasetQueryService} (originally Batch 5.5-only) so
 * that Batch 5.6's revision-specific Parquet export can reuse the exact same scope-resolution
 * and snapshot-pinning correctness guarantees rather than duplicating them — a MERGE decision
 * per the platform's "no blind duplication" rule, since both features need the identical
 * "never silently substitute the table's current HEAD for a published revision's data"
 * invariant.
 */
@Component
public class RevisionSnapshotResolver {

    private static final Logger log = LoggerFactory.getLogger(RevisionSnapshotResolver.class);

    private final ResearchDatasetRevisionRepository revisionRepository;
    private final ResearchDatasetConstituentRepository constituentRepository;
    private final DatasetProcessingJobRepository processingJobRepository;
    private final IcebergSnapshotInspectorClient snapshotInspectorClient;

    public RevisionSnapshotResolver(
            ResearchDatasetRevisionRepository revisionRepository,
            ResearchDatasetConstituentRepository constituentRepository,
            DatasetProcessingJobRepository processingJobRepository,
            IcebergSnapshotInspectorClient snapshotInspectorClient
    ) {
        this.revisionRepository = revisionRepository;
        this.constituentRepository = constituentRepository;
        this.processingJobRepository = processingJobRepository;
        this.snapshotInspectorClient = snapshotInspectorClient;
    }

    /**
     * Validates that {@code revisionId} belongs to {@code datasetId} and is published, resolves
     * the constituents matching the requested instrument/timeframe/date-range scope, and
     * resolves the pinned snapshot id (or {@code null}/empty if nothing matches the scope).
     *
     * @throws HistoricalJobNotFoundException if the revision doesn't exist or belongs to a
     *         different dataset
     * @throws InvalidHistoricalRequestException if the revision is not yet published
     * @throws IcebergQueryFailedException if a matched constituent's source job lacks a
     *         recorded snapshot id (a genuine data-integrity failure, never silently masked)
     */
    public Resolution resolve(
            UUID datasetId, UUID revisionId, UUID canonicalInstrumentId, String timeframe,
            Instant from, Instant to
    ) {
        ResearchDatasetRevision revision = revisionRepository.findById(revisionId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset revision not found: " + revisionId));
        if (!revision.researchDatasetId().equals(datasetId)) {
            throw new HistoricalJobNotFoundException(
                    "Research dataset revision " + revisionId + " does not belong to dataset " + datasetId);
        }
        if (revision.status() == RevisionStatus.PENDING) {
            throw new InvalidHistoricalRequestException(
                    "Revision " + revisionId + " is not yet published; cannot query an in-progress revision.");
        }

        LocalDate fromDate = from.atZone(ZoneOffset.UTC).toLocalDate();
        LocalDate toDate = to.atZone(ZoneOffset.UTC).toLocalDate();
        List<ResearchDatasetConstituent> matchingConstituents = constituentRepository.findByRevision(revisionId).stream()
                .filter(c -> c.canonicalInstrumentId().equals(canonicalInstrumentId))
                .filter(c -> c.timeframe().equals(timeframe))
                .filter(c -> !c.tradingDate().isBefore(fromDate) && !c.tradingDate().isAfter(toDate))
                .toList();

        if (matchingConstituents.isEmpty()) {
            log.info("RevisionSnapshotResolver: no constituent rows for revision={} instrument={} "
                            + "timeframe={} range=[{},{})", revisionId, canonicalInstrumentId, timeframe, fromDate, toDate);
            return new Resolution(List.of(), null);
        }

        Long pinnedSnapshotId = resolvePinnedSnapshotId(revisionId, matchingConstituents);
        return new Resolution(matchingConstituents, pinnedSnapshotId);
    }

    /**
     * Resolves the single Iceberg snapshot id to pin a query/export to, across every distinct
     * {@code produced_iceberg_snapshot_id} recorded by the source processing jobs backing the
     * matched constituents.
     *
     * <p><b>Task 1.5 / KI-09 fix</b>: when more than one distinct candidate snapshot id is
     * present, the true "latest" (i.e. the one whose commit supersedes the others in the
     * table's actual ancestry) is resolved via {@link IcebergSnapshotInspectorClient#resolveLatest}
     * using Iceberg's real {@code sequenceNumber()} ordering — raw numeric snapshot-id
     * comparison was previously used here but is not a valid ordering primitive: Iceberg assigns
     * snapshot ids essentially at random, with no monotonicity guarantee whatsoever.</p>
     *
     * <p><b>Batch 3 / R1.05 fix</b>: a single distinct candidate previously returned directly,
     * without ever confirming the snapshot still exists in the table — if {@code
     * IcebergCompactionJob}'s (opt-in) {@code ExpireSnapshots} maintenance had since expired it,
     * this would silently hand back a pin that no longer resolves to anything, deferring failure
     * to whichever downstream subprocess happened to dereference it. Every candidate count,
     * including one, is now routed through {@link IcebergSnapshotInspectorClient#resolveLatest},
     * which always verifies the candidate(s) still exist in the table and fails loudly (empty
     * result here, surfaced below as {@link IcebergQueryFailedException}) otherwise.</p>
     */
    private Long resolvePinnedSnapshotId(UUID revisionId, List<ResearchDatasetConstituent> constituents) {
        Set<UUID> sourceJobIds = constituents.stream()
                .map(ResearchDatasetConstituent::sourceJobId)
                .collect(java.util.stream.Collectors.toSet());

        Set<Long> candidateSnapshotIds = new java.util.TreeSet<>();
        for (UUID jobId : sourceJobIds) {
            DatasetProcessingJob job = processingJobRepository.findById(jobId)
                    .orElseThrow(() -> new IcebergQueryFailedException(
                            "Revision " + revisionId + " references source job " + jobId
                                    + " which no longer exists; cannot resolve a trustworthy snapshot pin."));
            if (job.producedIcebergSnapshotId() == null) {
                throw new IcebergQueryFailedException(
                        "Revision " + revisionId + "'s source job " + jobId + " has no recorded Iceberg "
                                + "snapshot id; cannot resolve a trustworthy snapshot pin for this revision.");
            }
            candidateSnapshotIds.add(job.producedIcebergSnapshotId());
        }

        return snapshotInspectorClient.resolveLatest(List.copyOf(candidateSnapshotIds))
                .orElseThrow(() -> new IcebergQueryFailedException(
                        "Revision " + revisionId + " is backed by " + candidateSnapshotIds.size()
                                + " distinct source-job snapshot id(s) " + candidateSnapshotIds
                                + " and the Iceberg snapshot inspector could not confirm a trustworthy pin "
                                + "(missing/expired snapshot, or ambiguous latest-resolution failure); "
                                + "refusing to guess or silently substitute the table's current data."));
    }

    /** @param matchingConstituents empty if nothing in the revision matches the requested scope */
    public record Resolution(List<ResearchDatasetConstituent> matchingConstituents, Long pinnedSnapshotId) {
        public boolean isEmpty() {
            return matchingConstituents.isEmpty();
        }
    }
}
