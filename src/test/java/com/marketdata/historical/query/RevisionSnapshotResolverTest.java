package com.marketdata.historical.query;

import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dataset.ConstituentAvailabilityStatus;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobRepository;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.RevisionCompletenessStatus;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.dataset.ResearchDatasetConstituentRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.dataset.RevisionStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies {@link RevisionSnapshotResolver}'s revision/scope validation and pinned-snapshot
 * resolution (extracted from {@code HistoricalDatasetQueryService} so Batch 5.6's export path
 * can reuse the exact same correctness guarantees).
 */
class RevisionSnapshotResolverTest {

    private ResearchDatasetRevisionRepository revisionRepository;
    private ResearchDatasetConstituentRepository constituentRepository;
    private DatasetProcessingJobRepository processingJobRepository;
    private RevisionSnapshotResolver resolver;

    private final UUID datasetId = UUID.randomUUID();
    private final UUID revisionId = UUID.randomUUID();
    private final UUID instrumentId = UUID.randomUUID();
    private final UUID sourceJobId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        revisionRepository = mock(ResearchDatasetRevisionRepository.class);
        constituentRepository = mock(ResearchDatasetConstituentRepository.class);
        processingJobRepository = mock(DatasetProcessingJobRepository.class);
        resolver = new RevisionSnapshotResolver(revisionRepository, constituentRepository, processingJobRepository);
    }

    private ResearchDatasetRevision publishedRevision() {
        return new ResearchDatasetRevision(
                revisionId, datasetId, 1, 1, Instant.parse("2024-01-01T00:00:00Z"),
                Instant.parse("2024-01-31T00:00:00Z"), RevisionCompletenessStatus.COMPLETE,
                "hash", RevisionStatus.PUBLISHED, sourceJobId, Instant.now(), Instant.now());
    }

    private ResearchDatasetConstituent constituent(LocalDate tradingDate) {
        return new ResearchDatasetConstituent(
                1L, revisionId, 123L, instrumentId, "1m", tradingDate,
                ConstituentAvailabilityStatus.AVAILABLE, sourceJobId, null, 375);
    }

    @Test
    void resolvesMaxSnapshotIdAcrossMatchingConstituents() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(LocalDate.of(2024, 1, 2))));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(sourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key", Instant.now(), Instant.now(), null, "flink-1", 777L, null)));

        RevisionSnapshotResolver.Resolution resolution = resolver.resolve(
                datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"));

        assertThat(resolution.isEmpty()).isFalse();
        assertThat(resolution.pinnedSnapshotId()).isEqualTo(777L);
        assertThat(resolution.matchingConstituents()).hasSize(1);
    }

    @Test
    void returnsEmptyResolutionWhenNoConstituentsMatchScope() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(List.of());

        RevisionSnapshotResolver.Resolution resolution = resolver.resolve(
                datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"));

        assertThat(resolution.isEmpty()).isTrue();
        assertThat(resolution.pinnedSnapshotId()).isNull();
    }

    @Test
    void throwsNotFoundWhenRevisionBelongsToAnotherDataset() {
        ResearchDatasetRevision wrongDataset = new ResearchDatasetRevision(
                revisionId, UUID.randomUUID(), 1, 1, Instant.now(), Instant.now(),
                RevisionCompletenessStatus.COMPLETE, "hash", RevisionStatus.PUBLISHED, sourceJobId,
                Instant.now(), Instant.now());
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(wrongDataset));

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(HistoricalJobNotFoundException.class);
    }

    @Test
    void throwsInvalidRequestWhenRevisionNotYetPublished() {
        ResearchDatasetRevision pending = new ResearchDatasetRevision(
                revisionId, datasetId, 1, 1, Instant.now(), Instant.now(),
                RevisionCompletenessStatus.COMPLETE, "hash", RevisionStatus.PENDING, sourceJobId,
                Instant.now(), null);
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(pending));

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(InvalidHistoricalRequestException.class);
    }

    @Test
    void throwsIcebergQueryFailedWhenSourceJobHasNoRecordedSnapshot() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(LocalDate.of(2024, 1, 2))));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.of(
                new DatasetProcessingJob(sourceJobId, ProcessingJobType.TIMEFRAME_DERIVATION, datasetId,
                        ProcessingJobStatus.COMPLETED, "key", Instant.now(), Instant.now(), null, "flink-1", null, null)));

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(IcebergQueryFailedException.class);
    }

    @Test
    void throwsIcebergQueryFailedWhenSourceJobNoLongerExists() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
        when(constituentRepository.findByRevision(revisionId)).thenReturn(
                List.of(constituent(LocalDate.of(2024, 1, 2))));
        when(processingJobRepository.findById(sourceJobId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> resolver.resolve(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z")))
                .isInstanceOf(IcebergQueryFailedException.class);
    }
}
