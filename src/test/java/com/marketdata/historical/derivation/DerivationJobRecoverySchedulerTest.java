package com.marketdata.historical.derivation;

import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobService;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DerivationJobRecoverySchedulerTest {

    private DatasetProcessingJobService processingJobService;
    private DerivationJobStatusPoller statusPoller;
    private FlinkRestClient flinkRestClient;
    private DerivationJobRecoveryScheduler scheduler;

    @BeforeEach
    void setUp() {
        processingJobService = mock(DatasetProcessingJobService.class);
        statusPoller = mock(DerivationJobStatusPoller.class);
        flinkRestClient = mock(FlinkRestClient.class);
        scheduler = new DerivationJobRecoveryScheduler(processingJobService, statusPoller, flinkRestClient, 600);
    }

    @Test
    void noopWhenNothingStuck() {
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of());

        scheduler.reclaimStuckRunningJobs();

        verify(statusPoller, never()).onTerminalFailure(any(), anyString());
    }

    @Test
    void reclaimsStuckJobViaStatusPollerTerminalFailureWhenNoSubmissionWasEverAttempted() {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob stuck = job(jobId, null);
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of(stuck));

        scheduler.reclaimStuckRunningJobs();

        verify(statusPoller).onTerminalFailure(eq(stuck), anyString());
        verify(flinkRestClient, never()).findJobIdByName(anyString());
    }

    @Test
    void continuesReclaimingRemainingJobsWhenOneFailsUnexpectedly() {
        UUID jobId1 = UUID.randomUUID();
        UUID jobId2 = UUID.randomUUID();
        DatasetProcessingJob stuck1 = job(jobId1, null);
        DatasetProcessingJob stuck2 = job(jobId2, null);
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of(stuck1, stuck2));
        org.mockito.Mockito.doThrow(new RuntimeException("db hiccup"))
                .when(statusPoller).onTerminalFailure(eq(stuck1), anyString());

        scheduler.reclaimStuckRunningJobs();

        verify(statusPoller, times(1)).onTerminalFailure(eq(stuck1), anyString());
        verify(statusPoller, times(1)).onTerminalFailure(eq(stuck2), anyString());
    }

    /** Part 1 residual remediation (item 6): a submission attempt was made (uncertain HTTP
     * outcome) and Flink actually has a job under the deterministic name -- must be adopted, not
     * failed/retried as a possible duplicate. */
    @Test
    void reconcilesUncertainSubmissionToExistingFlinkJobInsteadOfFailing() {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob stuck = job(jobId, Instant.now());
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of(stuck));
        String jobName = DerivationOrchestrationService.deterministicFlinkJobName(jobId);
        when(flinkRestClient.findJobIdByName(jobName))
                .thenReturn(new FlinkRestClient.JobLookupResult.Found("flink-job-abc"));

        scheduler.reclaimStuckRunningJobs();

        verify(processingJobService).recordFlinkJobId(jobId, "flink-job-abc");
        verify(statusPoller, never()).onTerminalFailure(any(), anyString());
    }

    /** A submission attempt was made, but Flink genuinely has no record of it under the
     * deterministic name -- safe to fail/retry since there is no risk of a duplicate. */
    @Test
    void failsWhenSubmissionWasAttemptedButFlinkHasNoMatchingJob() {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob stuck = job(jobId, Instant.now());
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of(stuck));
        when(flinkRestClient.findJobIdByName(anyString()))
                .thenReturn(new FlinkRestClient.JobLookupResult.ConfirmedNotFound());

        scheduler.reclaimStuckRunningJobs();

        verify(statusPoller).onTerminalFailure(eq(stuck), anyString());
        verify(processingJobService, never()).recordFlinkJobId(any(), anyString());
    }

    /** Batch 3 / R1.07: an uncertain reconciliation (Flink's own status genuinely unknown right
     * now) must neither fail/retry the job nor adopt a job id -- it must be left untouched for a
     * later sweep. */
    @Test
    void leavesJobUntouchedWhenReconciliationIsUncertain() {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob stuck = job(jobId, Instant.now());
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of(stuck));
        when(flinkRestClient.findJobIdByName(anyString()))
                .thenReturn(new FlinkRestClient.JobLookupResult.Uncertain("JobManager unreachable"));

        scheduler.reclaimStuckRunningJobs();

        verify(statusPoller, never()).onTerminalFailure(any(), anyString());
        verify(processingJobService, never()).recordFlinkJobId(any(), anyString());
    }

    private static DatasetProcessingJob job(UUID id, Instant submissionAttemptedAt) {
        return new DatasetProcessingJob(id, ProcessingJobType.TIMEFRAME_DERIVATION, null,
                ProcessingJobStatus.RUNNING, "key-" + id, Instant.now(), null, null, null, null, null, null, null,
                submissionAttemptedAt);
    }
}
