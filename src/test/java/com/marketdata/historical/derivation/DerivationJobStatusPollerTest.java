package com.marketdata.historical.derivation;

import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobService;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class DerivationJobStatusPollerTest {

    private final DatasetProcessingJobService processingJobService = mock(DatasetProcessingJobService.class);
    private final FlinkRestClient flinkRestClient = mock(FlinkRestClient.class);
    private final IcebergSnapshotInspectorClient snapshotInspectorClient = mock(IcebergSnapshotInspectorClient.class);
    private final StalePartitionReprocessingLinkRepository stalePartitionLinkRepository =
            mock(StalePartitionReprocessingLinkRepository.class);
    private final StaleCandlePartitionService staleCandlePartitionService = mock(StaleCandlePartitionService.class);
    private final HistoricalProcessingMetrics metrics = mock(HistoricalProcessingMetrics.class);
    private final DerivationJobStatusPoller poller = new DerivationJobStatusPoller(
            processingJobService, flinkRestClient, snapshotInspectorClient, stalePartitionLinkRepository,
            staleCandlePartitionService, metrics);

    private static DatasetProcessingJob job(UUID id, String flinkJobId) {
        return job(id, flinkJobId, null);
    }

    private static DatasetProcessingJob job(UUID id, String flinkJobId, Long preSubmissionSnapshotId) {
        return new DatasetProcessingJob(id, ProcessingJobType.TIMEFRAME_DERIVATION, null,
                ProcessingJobStatus.RUNNING, "key-" + id, Instant.now(), null, null, flinkJobId, null,
                preSubmissionSnapshotId);
    }

    @Test
    void doesNothingWhenNoRunningJobsExist() throws Exception {
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of());

        poller.pollRunningDerivationJobs();

        verify(flinkRestClient, never()).pollStatus(anyString());
    }

    @Test
    void onFinishedRecordsSnapshotThenCompletes() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(555L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService).recordProducedSnapshot(id, 555L);
        verify(processingJobService).complete(id);
    }

    @Test
    void onFinishedWithNoResolvableSnapshotStillCompletesWithoutRecordingASnapshot() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.empty());

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).recordProducedSnapshot(eq(id), org.mockito.ArgumentMatchers.anyLong());
        verify(processingJobService).complete(id);
    }

    @Test
    void onFinishedWithUnchangedSnapshotFromPreSubmissionBaselineIsMarkedFailedNotCompleted() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1", 555L);
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(555L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).recordProducedSnapshot(eq(id), anyLong());
        verify(processingJobService, never()).complete(id);
        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithChangedSnapshotFromPreSubmissionBaselineCompletesNormally() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1", 555L);
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(556L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService).recordProducedSnapshot(id, 556L);
        verify(processingJobService).complete(id);
        verify(processingJobService, never()).fail(eq(id), anyString());
    }

    @Test
    void onFailedMarksTheJobFailed() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FAILED);

        poller.pollRunningDerivationJobs();

        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onCanceledMarksTheJobFailed() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.CANCELED);

        poller.pollRunningDerivationJobs();

        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void stillRunningJobsAreLeftUntouched() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.RUNNING);

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService, never()).fail(eq(id), anyString());
    }

    @Test
    void onFinishedReconcilesTheLinkedStalePartitionWhenALinkExists() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(555L));
        LocalDate tradingDate = LocalDate.of(2024, 6, 10);
        when(stalePartitionLinkRepository.findByProcessingJobId(id)).thenReturn(Optional.of(
                new StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink(
                        id, 12345L, tradingDate, "1m", 3L)));

        poller.pollRunningDerivationJobs();

        verify(staleCandlePartitionService).reconcile(12345L, tradingDate, "1m", 3L, id);
    }

    @Test
    void onFinishedWithNoLinkedStalePartitionDoesNotCallReconcile() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(555L));

        poller.pollRunningDerivationJobs();

        verifyNoInteractions(staleCandlePartitionService);
    }

    @Test
    void onFailedAbandonsTheLinkedStalePartitionWhenALinkExists() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FAILED);
        LocalDate tradingDate = LocalDate.of(2024, 6, 10);
        when(stalePartitionLinkRepository.findByProcessingJobId(id)).thenReturn(Optional.of(
                new StalePartitionReprocessingLinkRepository.StalePartitionReprocessingLink(
                        id, 12345L, tradingDate, "1m", 3L)));

        poller.pollRunningDerivationJobs();

        verify(staleCandlePartitionService).abandonReprocessing(12345L, tradingDate, "1m");
        verify(staleCandlePartitionService, never()).reconcile(anyLong(), any(), anyString(), anyLong(), any());
    }

    @Test
    void oneJobFailingToPollDoesNotPreventOthersFromBeingProcessed() throws Exception {
        UUID failingPoll = UUID.randomUUID();
        UUID succeeding = UUID.randomUUID();
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(job(failingPoll, "flink-a"), job(succeeding, "flink-b")));
        when(flinkRestClient.pollStatus("flink-a")).thenThrow(new java.io.IOException("network blip"));
        when(flinkRestClient.pollStatus("flink-b")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(1L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService).complete(succeeding);
        verify(processingJobService, never()).fail(eq(failingPoll), anyString());
    }
}
