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
    private DerivationJobRecoveryScheduler scheduler;

    @BeforeEach
    void setUp() {
        processingJobService = mock(DatasetProcessingJobService.class);
        statusPoller = mock(DerivationJobStatusPoller.class);
        scheduler = new DerivationJobRecoveryScheduler(processingJobService, statusPoller, 600);
    }

    @Test
    void noopWhenNothingStuck() {
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of());

        scheduler.reclaimStuckRunningJobs();

        verify(statusPoller, never()).onTerminalFailure(any(), anyString());
    }

    @Test
    void reclaimsStuckJobViaStatusPollerTerminalFailure() {
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob stuck = job(jobId);
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of(stuck));

        scheduler.reclaimStuckRunningJobs();

        verify(statusPoller).onTerminalFailure(eq(stuck), anyString());
    }

    @Test
    void continuesReclaimingRemainingJobsWhenOneFailsUnexpectedly() {
        UUID jobId1 = UUID.randomUUID();
        UUID jobId2 = UUID.randomUUID();
        DatasetProcessingJob stuck1 = job(jobId1);
        DatasetProcessingJob stuck2 = job(jobId2);
        when(processingJobService.findStuckRunningWithoutFlinkJobId(eq(ProcessingJobType.TIMEFRAME_DERIVATION), any()))
                .thenReturn(List.of(stuck1, stuck2));
        org.mockito.Mockito.doThrow(new RuntimeException("db hiccup"))
                .when(statusPoller).onTerminalFailure(eq(stuck1), anyString());

        scheduler.reclaimStuckRunningJobs();

        verify(statusPoller, times(1)).onTerminalFailure(eq(stuck1), anyString());
        verify(statusPoller, times(1)).onTerminalFailure(eq(stuck2), anyString());
    }

    private static DatasetProcessingJob job(UUID id) {
        return new DatasetProcessingJob(id, ProcessingJobType.TIMEFRAME_DERIVATION, null,
                ProcessingJobStatus.RUNNING, "key-" + id, Instant.now(), null, null, null, null, null);
    }
}
