package com.marketdata.historical.export;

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

class ExportJobRecoverySchedulerTest {

    private ExportJobService exportJobService;
    private ExportJobRepository exportJobRepository;
    private ExportJobExecutionService executionService;
    private ExportJobRecoveryScheduler scheduler;

    @BeforeEach
    void setUp() {
        exportJobService = mock(ExportJobService.class);
        exportJobRepository = mock(ExportJobRepository.class);
        executionService = mock(ExportJobExecutionService.class);
        scheduler = new ExportJobRecoveryScheduler(exportJobService, exportJobRepository, executionService, 600);
    }

    @Test
    void noopWhenNothingStuck() {
        when(exportJobRepository.findStuckRunning(any())).thenReturn(List.of());

        scheduler.reclaimStuckRunningJobs();

        verify(exportJobService, never()).fail(any(), anyString());
        verify(executionService, never()).executeAsync(any());
    }

    @Test
    void reclaimsStuckJobByForceFailingThenReExecuting() {
        UUID jobId = UUID.randomUUID();
        ExportJob stuck = new ExportJob(jobId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "1m",
                Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"),
                ExportJobStatus.RUNNING, "key-1", null, null, null, null, null, null, null, null,
                Instant.now(), Instant.now(), null);
        when(exportJobRepository.findStuckRunning(any())).thenReturn(List.of(stuck));

        scheduler.reclaimStuckRunningJobs();

        verify(exportJobService).fail(eq(jobId), anyString());
        verify(executionService).executeAsync(jobId);
    }

    @Test
    void continuesReclaimingRemainingJobsWhenOneFailsUnexpectedly() {
        UUID jobId1 = UUID.randomUUID();
        UUID jobId2 = UUID.randomUUID();
        ExportJob stuck1 = stuckJob(jobId1);
        ExportJob stuck2 = stuckJob(jobId2);
        when(exportJobRepository.findStuckRunning(any())).thenReturn(List.of(stuck1, stuck2));
        org.mockito.Mockito.doThrow(new RuntimeException("db hiccup")).when(exportJobService).fail(eq(jobId1), anyString());

        scheduler.reclaimStuckRunningJobs();

        verify(exportJobService, times(1)).fail(eq(jobId1), anyString());
        verify(exportJobService, times(1)).fail(eq(jobId2), anyString());
        verify(executionService, never()).executeAsync(jobId1);
        verify(executionService).executeAsync(jobId2);
    }

    private ExportJob stuckJob(UUID jobId) {
        return new ExportJob(jobId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "1m",
                Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"),
                ExportJobStatus.RUNNING, "key-" + jobId, null, null, null, null, null, null, null, null,
                Instant.now(), Instant.now(), null);
    }
}
