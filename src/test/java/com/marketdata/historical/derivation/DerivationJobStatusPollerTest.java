package com.marketdata.historical.derivation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobService;
import com.marketdata.historical.dataset.DatasetProcessingJobTaskRepository;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Part 1 residual remediation item 4: {@link DerivationJobStatusPoller#onFinished} must verify
 * job-specific output commit evidence (the job's results file) rather than a global Iceberg
 * snapshot-id diff. These tests write real temp files to exercise the actual file-reading logic.
 */
class DerivationJobStatusPollerTest {

    private final DatasetProcessingJobService processingJobService = mock(DatasetProcessingJobService.class);
    private final FlinkRestClient flinkRestClient = mock(FlinkRestClient.class);
    private final IcebergSnapshotInspectorClient snapshotInspectorClient = mock(IcebergSnapshotInspectorClient.class);
    private final StalePartitionReprocessingLinkRepository stalePartitionLinkRepository =
            mock(StalePartitionReprocessingLinkRepository.class);
    private final StaleCandlePartitionService staleCandlePartitionService = mock(StaleCandlePartitionService.class);
    private final HistoricalProcessingMetrics metrics = mock(HistoricalProcessingMetrics.class);
    private final DatasetProcessingJobTaskRepository taskRepository = mock(DatasetProcessingJobTaskRepository.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final DerivationJobStatusPoller poller = new DerivationJobStatusPoller(
            processingJobService, flinkRestClient, snapshotInspectorClient, taskRepository,
            stalePartitionLinkRepository, staleCandlePartitionService, metrics, objectMapper);

    private final List<Path> tempFiles = new ArrayList<>();

    @AfterEach
    void cleanup() {
        tempFiles.forEach(p -> {
            try {
                Files.deleteIfExists(p);
            } catch (IOException ignored) {
                // best-effort temp-file cleanup
            }
        });
    }

    private Path resultsFile(String... jsonLines) throws IOException {
        Path path = Files.createTempFile("derivation-results", ".jsonl");
        tempFiles.add(path);
        Files.write(path, List.of(jsonLines), StandardCharsets.UTF_8);
        return path;
    }

    private static DatasetProcessingJob job(UUID id, String flinkJobId, Integer expectedTaskCount,
            String resultsFilePath) {
        return new DatasetProcessingJob(id, ProcessingJobType.TIMEFRAME_DERIVATION, null,
                ProcessingJobStatus.RUNNING, "key-" + id, Instant.now(), null, null, flinkJobId, null,
                null, expectedTaskCount, resultsFilePath, null);
    }

    private static String successLine(String instrumentId, int producedCandleCount) {
        return "{\"canonicalInstrumentId\":\"" + instrumentId + "\",\"tradingDate\":\"2024-06-10\","
                + "\"producedCandleCount\":" + producedCandleCount + ",\"partialCandleCount\":0,"
                + "\"missingBucketCount\":0,\"skippedAlreadyCommitted\":false,\"errorMessage\":null}";
    }

    private static String failureLine(String instrumentId, String errorMessage) {
        return "{\"canonicalInstrumentId\":\"" + instrumentId + "\",\"tradingDate\":\"2024-06-10\","
                + "\"producedCandleCount\":0,\"partialCandleCount\":0,"
                + "\"missingBucketCount\":0,\"skippedAlreadyCommitted\":false,\"errorMessage\":\""
                + errorMessage + "\"}";
    }

    private static String successLineWithOperationId(String instrumentId, int producedCandleCount, String operationId) {
        return "{\"canonicalInstrumentId\":\"" + instrumentId + "\",\"tradingDate\":\"2024-06-10\","
                + "\"operationId\":\"" + operationId + "\",\"producedCandleCount\":" + producedCandleCount
                + ",\"partialCandleCount\":0,\"missingBucketCount\":0,\"skippedAlreadyCommitted\":false,"
                + "\"errorMessage\":null}";
    }

    private static DatasetProcessingJobTaskRepository.ExpectedTask expectedTask(String operationId) {
        return new DatasetProcessingJobTaskRepository.ExpectedTask(
                operationId, "NSE:RELIANCE", LocalDate.of(2024, 6, 10));
    }

    @Test
    void doesNothingWhenNoRunningJobsExist() throws Exception {
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of());

        poller.pollRunningDerivationJobs();

        verify(flinkRestClient, never()).pollStatus(anyString());
    }

    @Test
    void onFinishedWithACompleteAllSuccessResultsFileCompletesAndRecordsSnapshot() throws Exception {
        UUID id = UUID.randomUUID();
        Path results = resultsFile(successLine("NSE:RELIANCE", 5));
        DatasetProcessingJob running = job(id, "flink-1", 1, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(555L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService).recordProducedSnapshot(id, 555L);
        verify(processingJobService).complete(id);
        verify(processingJobService, never()).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithALegitimateAllZeroCandleResultsFileStillCompletes() throws Exception {
        UUID id = UUID.randomUUID();
        Path results = resultsFile(successLine("NSE:RELIANCE", 0));
        DatasetProcessingJob running = job(id, "flink-1", 1, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.empty());

        poller.pollRunningDerivationJobs();

        verify(processingJobService).complete(id);
        verify(processingJobService, never()).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithNoResultsFilePathIsMarkedFailedNotCompleted() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1", 1, null);
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithAMissingResultsFileOnDiskIsMarkedFailedNotCompleted() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1", 1, "/nonexistent/path/does-not-exist.jsonl");
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithFewerResultLinesThanExpectedTaskCountIsMarkedFailedNotCompleted() throws Exception {
        UUID id = UUID.randomUUID();
        Path results = resultsFile(successLine("NSE:RELIANCE", 5));
        DatasetProcessingJob running = job(id, "flink-1", 2, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithAnErrorReportingLineIsMarkedFailedNotCompleted() throws Exception {
        UUID id = UUID.randomUUID();
        Path results = resultsFile(
                successLine("NSE:RELIANCE", 5),
                failureLine("NSE:TCS", "replace() threw: constraint violation"));
        DatasetProcessingJob running = job(id, "flink-1", 2, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onFailedMarksTheJobFailed() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1", null, null);
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FAILED);

        poller.pollRunningDerivationJobs();

        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onCanceledMarksTheJobFailed() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1", null, null);
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.CANCELED);

        poller.pollRunningDerivationJobs();

        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void stillRunningJobsAreLeftUntouched() throws Exception {
        UUID id = UUID.randomUUID();
        DatasetProcessingJob running = job(id, "flink-1", null, null);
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
        Path results = resultsFile(successLine("NSE:RELIANCE", 5));
        DatasetProcessingJob running = job(id, "flink-1", 1, results.toString());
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
        Path results = resultsFile(successLine("NSE:RELIANCE", 5));
        DatasetProcessingJob running = job(id, "flink-1", 1, results.toString());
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
        DatasetProcessingJob running = job(id, "flink-1", null, null);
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
        Path results = resultsFile(successLine("NSE:RELIANCE", 5));
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(job(failingPoll, "flink-a", null, null),
                        job(succeeding, "flink-b", 1, results.toString())));
        when(flinkRestClient.pollStatus("flink-a")).thenThrow(new java.io.IOException("network blip"));
        when(flinkRestClient.pollStatus("flink-b")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(1L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService).complete(succeeding);
        verify(processingJobService, never()).fail(eq(failingPoll), anyString());
    }

    // --- Batch 3 / R1.06 + R1.09 tests ---

    @Test
    void onFinishedWithExpectedTasksUsesResolveJobSnapshotInsteadOfCurrentSnapshotId() throws Exception {
        UUID id = UUID.randomUUID();
        String operationId = "derive:NSE:RELIANCE:2024-06-10:1m,5m";
        Path results = resultsFile(successLineWithOperationId("NSE:RELIANCE", 5, operationId));
        DatasetProcessingJob running = job(id, "flink-1", 1, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(taskRepository.findExpectedTasks(id)).thenReturn(List.of(expectedTask(operationId)));
        when(snapshotInspectorClient.resolveJobSnapshot(eq(List.of(operationId)), any()))
                .thenReturn(Optional.of(777L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService).recordProducedSnapshot(id, 777L);
        verify(processingJobService).complete(id);
        verify(snapshotInspectorClient, never()).currentSnapshotId();
    }

    @Test
    void onFinishedLeavesJobRunningWhenResolveJobSnapshotFindsNoCoveringSnapshotYet() throws Exception {
        UUID id = UUID.randomUUID();
        String operationId = "derive:NSE:RELIANCE:2024-06-10:1m,5m";
        Path results = resultsFile(successLineWithOperationId("NSE:RELIANCE", 5, operationId));
        DatasetProcessingJob running = job(id, "flink-1", 1, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(taskRepository.findExpectedTasks(id)).thenReturn(List.of(expectedTask(operationId)));
        when(snapshotInspectorClient.resolveJobSnapshot(eq(List.of(operationId)), any()))
                .thenReturn(Optional.empty());

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService, never()).fail(eq(id), anyString());
        verify(processingJobService, never()).recordProducedSnapshot(eq(id), anyLong());
    }

    @Test
    void onFinishedWithZeroCandleAndSkippedTasksFallsBackToCurrentSnapshotIdWithoutResolvingJobSnapshot() throws Exception {
        UUID id = UUID.randomUUID();
        String operationId = "derive:NSE:RELIANCE:2024-06-10:1m,5m";
        Path results = resultsFile(successLineWithOperationId("NSE:RELIANCE", 0, operationId));
        DatasetProcessingJob running = job(id, "flink-1", 1, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(taskRepository.findExpectedTasks(id)).thenReturn(List.of(expectedTask(operationId)));
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(555L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService).recordProducedSnapshot(id, 555L);
        verify(processingJobService).complete(id);
        verify(snapshotInspectorClient, never()).resolveJobSnapshot(any(), any());
    }

    @Test
    void onFinishedWithIdentityReconciliationMissingExpectedTaskIsMarkedFailedNotCompleted() throws Exception {
        UUID id = UUID.randomUUID();
        String operationId = "derive:NSE:RELIANCE:2024-06-10:1m,5m";
        Path results = resultsFile(successLineWithOperationId("NSE:RELIANCE", 5, operationId));
        DatasetProcessingJob running = job(id, "flink-1", 2, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(taskRepository.findExpectedTasks(id)).thenReturn(List.of(
                expectedTask(operationId), expectedTask("derive:NSE:TCS:2024-06-10:1m,5m")));

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithIdentityReconciliationUnexpectedTaskIsMarkedFailedNotCompleted() throws Exception {
        UUID id = UUID.randomUUID();
        String operationId = "derive:NSE:RELIANCE:2024-06-10:1m,5m";
        String unexpectedId = "derive:NSE:TCS:2024-06-10:1m,5m";
        Path results = resultsFile(
                successLineWithOperationId("NSE:RELIANCE", 5, operationId),
                successLineWithOperationId("NSE:TCS", 5, unexpectedId));
        DatasetProcessingJob running = job(id, "flink-1", 2, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(taskRepository.findExpectedTasks(id)).thenReturn(List.of(expectedTask(operationId)));

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithIdentityReconciliationDuplicateTaskResultIsMarkedFailedNotCompleted() throws Exception {
        UUID id = UUID.randomUUID();
        String operationId = "derive:NSE:RELIANCE:2024-06-10:1m,5m";
        Path results = resultsFile(
                successLineWithOperationId("NSE:RELIANCE", 5, operationId),
                successLineWithOperationId("NSE:RELIANCE", 5, operationId));
        DatasetProcessingJob running = job(id, "flink-1", 2, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(taskRepository.findExpectedTasks(id)).thenReturn(List.of(expectedTask(operationId)));

        poller.pollRunningDerivationJobs();

        verify(processingJobService, never()).complete(id);
        verify(processingJobService).fail(eq(id), anyString());
    }

    @Test
    void onFinishedWithTrailingBlankLinesIsNotMistakenForIncompleteOutput() throws Exception {
        UUID id = UUID.randomUUID();
        Path results = resultsFile(successLine("NSE:RELIANCE", 5), "", "   ");
        DatasetProcessingJob running = job(id, "flink-1", 1, results.toString());
        when(processingJobService.findRunningWithFlinkJobId(ProcessingJobType.TIMEFRAME_DERIVATION))
                .thenReturn(List.of(running));
        when(flinkRestClient.pollStatus("flink-1")).thenReturn(FlinkJobState.FINISHED);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(Optional.of(555L));

        poller.pollRunningDerivationJobs();

        verify(processingJobService).complete(id);
        verify(processingJobService, never()).fail(eq(id), anyString());
    }
}
