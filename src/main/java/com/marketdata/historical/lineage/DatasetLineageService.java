package com.marketdata.historical.lineage;

import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobRepository;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.dataset.ResearchDatasetConstituentRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.derivation.StalePartitionReprocessingLinkRepository;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Batch 5.7: dataset-to-constituent and constituent-to-source-job lineage, reusing the existing
 * Phase 5.1/5.2/5.3 persistence (no new tables) — {@code research_dataset_constituents} already
 * carries {@code sourceJobId}; {@code dataset_processing_jobs} already carries {@code
 * flinkJobId}/{@code producedIcebergSnapshotId}/{@code idempotencyKey} (the last of which is the
 * concrete, already-persisted "reproducibility" proof: an identical resubmission resolves to the
 * exact same job/snapshot rather than silently recomputing). Correction history is surfaced via
 * {@code stale_partition_reprocessing_jobs} (Batch 5.3) when a source job was itself a
 * reprocessing attempt triggered by a live correction.
 */
@Service
public class DatasetLineageService {

    private final ResearchDatasetRevisionRepository revisionRepository;
    private final ResearchDatasetConstituentRepository constituentRepository;
    private final DatasetProcessingJobRepository processingJobRepository;
    private final StalePartitionReprocessingLinkRepository reprocessingLinkRepository;

    public DatasetLineageService(
            ResearchDatasetRevisionRepository revisionRepository,
            ResearchDatasetConstituentRepository constituentRepository,
            DatasetProcessingJobRepository processingJobRepository,
            StalePartitionReprocessingLinkRepository reprocessingLinkRepository
    ) {
        this.revisionRepository = revisionRepository;
        this.constituentRepository = constituentRepository;
        this.processingJobRepository = processingJobRepository;
        this.reprocessingLinkRepository = reprocessingLinkRepository;
    }

    public DatasetLineageResponse getLineage(UUID datasetId, UUID revisionId) {
        ResearchDatasetRevision revision = revisionRepository.findById(revisionId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset revision not found: " + revisionId));
        if (!revision.researchDatasetId().equals(datasetId)) {
            throw new HistoricalJobNotFoundException(
                    "Research dataset revision " + revisionId + " does not belong to dataset " + datasetId);
        }

        List<ResearchDatasetConstituent> constituents = constituentRepository.findByRevision(revisionId);
        // Cache per distinct source job id -- a single derivation job typically contributes many
        // constituent rows (one per instrument/timeframe/date in its scope), so avoid redundant
        // lookups for the common case of a few jobs backing hundreds of constituents. Values are
        // wrapped in Optional because Map#computeIfAbsent does not cache a null mapping result --
        // without the wrapper, every constituent whose source job (or correction link) is absent
        // would re-query the repository instead of reusing the cached "not found" result.
        Map<UUID, Optional<DatasetProcessingJob>> jobCache = new HashMap<>();
        Map<UUID, Optional<StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink>> linkCache =
                new HashMap<>();

        List<ConstituentLineage> lineages = constituents.stream()
                .map(c -> toLineage(c, jobCache, linkCache))
                .toList();

        long distinctSourceJobCount = constituents.stream().map(ResearchDatasetConstituent::sourceJobId).distinct().count();
        return new DatasetLineageResponse(
                datasetId, revisionId, revision.revisionNumber(), revision.status(),
                revision.outputContentHash(), revision.producedByJobId(),
                lineages.size(), (int) distinctSourceJobCount, lineages);
    }

    private ConstituentLineage toLineage(
            ResearchDatasetConstituent constituent,
            Map<UUID, Optional<DatasetProcessingJob>> jobCache,
            Map<UUID, Optional<StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink>> linkCache
    ) {
        DatasetProcessingJob job = jobCache.computeIfAbsent(constituent.sourceJobId(),
                processingJobRepository::findById).orElse(null);
        StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink correctionLink =
                job == null ? null : linkCache.computeIfAbsent(job.id(),
                        reprocessingLinkRepository::findByProcessingJobId).orElse(null);

        return new ConstituentLineage(
                constituent.instrumentToken(),
                constituent.canonicalInstrumentId(),
                constituent.timeframe(),
                constituent.tradingDate(),
                constituent.availabilityStatus(),
                constituent.sourceJobId(),
                constituent.supersededByJobId(),
                job == null ? null : job.jobType(),
                job == null ? null : job.status(),
                job == null ? null : job.idempotencyKey(),
                job == null ? null : job.flinkJobId(),
                job == null ? null : job.producedIcebergSnapshotId(),
                correctionLink != null,
                correctionLink == null ? null : correctionLink.claimedGeneration());
    }

    /** Aggregate lineage for a single published revision. */
    public record DatasetLineageResponse(
            UUID researchDatasetId,
            UUID researchDatasetRevisionId,
            int revisionNumber,
            com.marketdata.historical.dataset.RevisionStatus revisionStatus,
            String outputContentHash,
            UUID revisionProducedByJobId,
            int constituentCount,
            int distinctSourceJobCount,
            List<ConstituentLineage> constituents
    ) {
    }

    /** Per-constituent lineage chain: constituent -> source job -> (optional) triggering correction. */
    public record ConstituentLineage(
            long instrumentToken,
            UUID canonicalInstrumentId,
            String timeframe,
            java.time.LocalDate tradingDate,
            com.marketdata.historical.dataset.ConstituentAvailabilityStatus availabilityStatus,
            UUID sourceJobId,
            UUID supersededByJobId,
            com.marketdata.historical.dataset.ProcessingJobType sourceJobType,
            com.marketdata.historical.dataset.ProcessingJobStatus sourceJobStatus,
            String sourceJobIdempotencyKey,
            String sourceJobFlinkJobId,
            Long sourceJobProducedSnapshotId,
            boolean triggeredByCorrection,
            Long correctionClaimedGeneration
    ) {
    }
}
