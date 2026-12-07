package com.marketdata.historical.derivation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobService;
import com.marketdata.historical.dataset.DatasetProcessingJobTaskRepository;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DerivationOrchestrationServiceTest {

    private final TradingCalendarService tradingCalendarService = mock(TradingCalendarService.class);
    private final DerivationSessionBoundaryResolver sessionBoundaryResolver =
            new DerivationSessionBoundaryResolver(tradingCalendarService);
    private final FlinkRestClient flinkRestClient = mock(FlinkRestClient.class);
    private final DatasetProcessingJobService processingJobService = mock(DatasetProcessingJobService.class);
    private final IcebergSnapshotInspectorClient snapshotInspectorClient = mock(IcebergSnapshotInspectorClient.class);
    private final DatasetProcessingJobTaskRepository taskRepository = mock(DatasetProcessingJobTaskRepository.class);
    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    private final DerivationOrchestrationService orchestrationService = new DerivationOrchestrationService(
            sessionBoundaryResolver, flinkRestClient, processingJobService, objectMapper, snapshotInspectorClient,
            taskRepository, "./flink-derivation-results");

    @BeforeEach
    void stubTradingDay() {
        LocalDate date = LocalDate.of(2024, 6, 10);
        when(tradingCalendarService.getSessionWindow(eq(date), any())).thenReturn(new TradingSessionWindow(
                date, MarketSegment.NSE_EQUITY, MarketSessionState.CLOSED,
                LocalTime.of(9, 0), LocalTime.of(9, 15), LocalTime.of(9, 15), LocalTime.of(15, 30),
                LocalTime.of(16, 0), true));
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(java.util.Optional.empty());
        when(flinkRestClient.findJobIdByName(anyString()))
                .thenReturn(new FlinkRestClient.JobLookupResult.ConfirmedNotFound());
    }

    @Test
    void submitsANewBatchAndRecordsTheReturnedFlinkJobId() throws Exception {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob startedJob = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION,
                null, ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, null, null, null, null, null, null);
        when(processingJobService.startOrResume(eq(ProcessingJobType.TIMEFRAME_DERIVATION), eq(null), anyString()))
                .thenReturn(startedJob);
        when(flinkRestClient.submitJob(anyString(), anyString(), anyString())).thenReturn("flink-job-1");

        DatasetProcessingJob result = orchestrationService.submitDerivationBatch(
                List.of("NSE:RELIANCE"), "KITE",
                LocalDate.of(2024, 6, 10), LocalDate.of(2024, 6, 10),
                MarketSegment.NSE_EQUITY, List.of("PT5M"));

        assertThat(result).isEqualTo(startedJob);
        verify(processingJobService).recordSubmissionAttempted(jobId);
        verify(processingJobService).recordFlinkJobId(jobId, "flink-job-1");
        verify(processingJobService).recordResultsFile(eq(jobId), eq(1),
                eq("./flink-derivation-results/" + jobId + ".jsonl"));
    }

    @Test
    void capturesPreSubmissionIcebergSnapshotBeforeSubmittingToFlink() throws Exception {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob startedJob = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION,
                null, ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, null, null, null, null, null, null);
        when(processingJobService.startOrResume(eq(ProcessingJobType.TIMEFRAME_DERIVATION), eq(null), anyString()))
                .thenReturn(startedJob);
        when(snapshotInspectorClient.currentSnapshotId()).thenReturn(java.util.Optional.of(42L));
        when(flinkRestClient.submitJob(anyString(), anyString(), anyString())).thenReturn("flink-job-1");

        orchestrationService.submitDerivationBatch(
                List.of("NSE:RELIANCE"), "KITE",
                LocalDate.of(2024, 6, 10), LocalDate.of(2024, 6, 10),
                MarketSegment.NSE_EQUITY, List.of("PT5M"));

        verify(processingJobService).recordPreSubmissionSnapshot(jobId, 42L);
    }

    @Test
    void skipsResubmissionWhenTheBatchAlreadyHasAFlinkJobId() {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob alreadySubmitted = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION,
                null, ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, "existing-flink-job", null, null, null, null, null);
        when(processingJobService.startOrResume(any(), any(), anyString())).thenReturn(alreadySubmitted);

        DatasetProcessingJob result = orchestrationService.submitDerivationBatch(
                List.of("NSE:RELIANCE"), "KITE",
                LocalDate.of(2024, 6, 10), LocalDate.of(2024, 6, 10),
                MarketSegment.NSE_EQUITY, List.of("PT5M"));

        assertThat(result).isEqualTo(alreadySubmitted);
        verify(processingJobService, never()).recordFlinkJobId(any(), anyString());
    }

    @Test
    void marksJobFailedAndRethrowsWhenFlinkSubmissionFailsAndFlinkHasNoReconcilableJob() throws Exception {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob startedJob = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION,
                null, ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, null, null, null, null, null, null);
        when(processingJobService.startOrResume(any(), any(), anyString())).thenReturn(startedJob);
        when(flinkRestClient.submitJob(anyString(), anyString(), anyString()))
                .thenThrow(new FlinkRestClient.FlinkSubmissionException("boom"));

        assertThatThrownBy(() -> orchestrationService.submitDerivationBatch(
                List.of("NSE:RELIANCE"), "KITE",
                LocalDate.of(2024, 6, 10), LocalDate.of(2024, 6, 10),
                MarketSegment.NSE_EQUITY, List.of("PT5M")))
                .isInstanceOf(DerivationOrchestrationService.DerivationSubmissionException.class);

        verify(processingJobService).fail(eq(jobId), anyString());
        verify(processingJobService, never()).recordFlinkJobId(any(), anyString());
    }

    /** Part 1 residual remediation (item 6): the submission HTTP call itself fails/times out,
     * but Flink actually accepted the request under the deterministic job name -- this must be
     * adopted, never treated as a failed/retryable submission (which would risk a duplicate). */
    @Test
    void adoptsExistingFlinkJobWhenSubmissionCallFailsButFlinkAlreadyAcceptedIt() throws Exception {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob startedJob = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION,
                null, ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, null, null, null, null, null, null);
        when(processingJobService.startOrResume(any(), any(), anyString())).thenReturn(startedJob);
        when(flinkRestClient.submitJob(anyString(), anyString(), anyString()))
                .thenThrow(new FlinkRestClient.FlinkSubmissionException("timeout"));
        when(flinkRestClient.findJobIdByName(DerivationOrchestrationService.deterministicFlinkJobName(jobId)))
                .thenReturn(new FlinkRestClient.JobLookupResult.Found("flink-job-reconciled"));

        DatasetProcessingJob result = orchestrationService.submitDerivationBatch(
                List.of("NSE:RELIANCE"), "KITE",
                LocalDate.of(2024, 6, 10), LocalDate.of(2024, 6, 10),
                MarketSegment.NSE_EQUITY, List.of("PT5M"));

        assertThat(result).isEqualTo(startedJob);
        verify(processingJobService).recordFlinkJobId(jobId, "flink-job-reconciled");
        verify(processingJobService, never()).fail(any(), anyString());
    }

    /** Batch 3 / R1.07: the submission HTTP call fails, and the subsequent reconciliation
     * lookup is itself uncertain (Flink's own status cannot be determined, e.g. JobManager
     * unreachable) -- the job must neither be failed/rethrown nor adopted as a Flink job, since
     * either risks either losing a job Flink actually accepted or fabricating a job id. It is
     * left RUNNING with no flink_job_id for the stuck-job recovery sweep to resolve later. */
    @Test
    void doesNotFailOrAdoptWhenSubmissionCallFailsAndReconciliationIsUncertain() throws Exception {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob startedJob = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION,
                null, ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, null, null, null, null, null, null);
        when(processingJobService.startOrResume(any(), any(), anyString())).thenReturn(startedJob);
        when(flinkRestClient.submitJob(anyString(), anyString(), anyString()))
                .thenThrow(new FlinkRestClient.FlinkSubmissionException("timeout"));
        when(flinkRestClient.findJobIdByName(DerivationOrchestrationService.deterministicFlinkJobName(jobId)))
                .thenReturn(new FlinkRestClient.JobLookupResult.Uncertain("JobManager unreachable"));

        DatasetProcessingJob result = orchestrationService.submitDerivationBatch(
                List.of("NSE:RELIANCE"), "KITE",
                LocalDate.of(2024, 6, 10), LocalDate.of(2024, 6, 10),
                MarketSegment.NSE_EQUITY, List.of("PT5M"));

        assertThat(result).isEqualTo(startedJob);
        verify(processingJobService, never()).recordFlinkJobId(any(), anyString());
        verify(processingJobService, never()).fail(any(), anyString());
    }

    @Test
    void throwsWhenScopeResolvesToZeroTradingDayTasks() {
        LocalDate nonTradingDate = LocalDate.of(2024, 6, 9);
        when(tradingCalendarService.getSessionWindow(eq(nonTradingDate), any()))
                .thenReturn(TradingSessionWindow.closed(nonTradingDate, MarketSegment.NSE_EQUITY));

        assertThatThrownBy(() -> orchestrationService.submitDerivationBatch(
                List.of("NSE:RELIANCE"), "KITE", nonTradingDate, nonTradingDate,
                MarketSegment.NSE_EQUITY, List.of("PT5M")))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void sameScopeProducesTheSameIdempotencyKeyAcrossSeparateInvocations() throws Exception {
        when(processingJobService.startOrResume(any(), any(), anyString()))
                .thenAnswer(invocation -> new DatasetProcessingJob(UUID.randomUUID(),
                        ProcessingJobType.TIMEFRAME_DERIVATION, null, ProcessingJobStatus.RUNNING,
                        invocation.getArgument(2), Instant.now(), null, null, null, null, null, null, null, null));
        when(flinkRestClient.submitJob(anyString(), anyString(), anyString())).thenReturn("job-x");

        orchestrationService.submitDerivationBatch(List.of("NSE:RELIANCE"), "KITE",
                LocalDate.of(2024, 6, 10), LocalDate.of(2024, 6, 10), MarketSegment.NSE_EQUITY, List.of("PT5M"));
        orchestrationService.submitDerivationBatch(List.of("NSE:RELIANCE"), "KITE",
                LocalDate.of(2024, 6, 10), LocalDate.of(2024, 6, 10), MarketSegment.NSE_EQUITY, List.of("PT5M"));

        org.mockito.ArgumentCaptor<String> keyCaptor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(processingJobService, org.mockito.Mockito.times(2))
                .startOrResume(any(), any(), keyCaptor.capture());
        List<String> keys = keyCaptor.getAllValues();
        assertThat(keys.get(0)).isEqualTo(keys.get(1));
    }
}
