package com.marketdata.historical.export;

import com.marketdata.historical.dataset.ConstituentAvailabilityStatus;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import com.marketdata.historical.query.RevisionSnapshotResolver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExportJobExecutionServiceTest {

    private ExportJobService exportJobService;
    private RevisionSnapshotResolver snapshotResolver;
    private ParquetExportClient exportClient;
    private HistoricalProcessingMetrics metrics;
    private ExportJobExecutionService executionService;

    private final UUID jobId = UUID.randomUUID();
    private final UUID datasetId = UUID.randomUUID();
    private final UUID revisionId = UUID.randomUUID();
    private final UUID instrumentId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        exportJobService = mock(ExportJobService.class);
        snapshotResolver = mock(RevisionSnapshotResolver.class);
        exportClient = mock(ParquetExportClient.class);
        metrics = mock(HistoricalProcessingMetrics.class);
        executionService = new ExportJobExecutionService(exportJobService, snapshotResolver, exportClient, metrics, 1000000, 60);
    }

    private ExportJob pendingJob() {
        return new ExportJob(jobId, datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"),
                ExportJobStatus.RUNNING, "key-1", null, null, null, null, null, null, null, null,
                Instant.now(), Instant.now(), null);
    }

    private ResearchDatasetConstituent constituent() {
        return new ResearchDatasetConstituent(1L, revisionId, 123L, instrumentId, "1m",
                LocalDate.of(2024, 1, 1), ConstituentAvailabilityStatus.AVAILABLE, UUID.randomUUID(), null, 375);
    }

    @Test
    void skipsExecutionWhenAlreadyRunningOrTerminal() {
        when(exportJobService.tryStartRunning(jobId)).thenReturn(false);

        executionService.executeAsync(jobId);

        verify(snapshotResolver, never()).resolve(any(), any(), any(), anyString(), any(), any());
        verify(exportClient, never()).export(anyString(), anyString(), any(), any(), any(),
                org.mockito.ArgumentMatchers.anyInt(), anyString());
    }

    @Test
    void completesWithZeroRowsWhenScopeEmpty() {
        when(exportJobService.tryStartRunning(jobId)).thenReturn(true);
        when(exportJobService.findById(jobId)).thenReturn(Optional.of(pendingJob()));
        when(snapshotResolver.resolve(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"), any(), any()))
                .thenReturn(new RevisionSnapshotResolver.Resolution(List.of(), null));

        executionService.executeAsync(jobId);

        verify(exportJobService).complete(jobId, null, null, 0, 0, false, null, null);
        verify(exportClient, never()).export(anyString(), anyString(), any(), any(), any(), org.mockito.ArgumentMatchers.anyInt(), anyString());
    }

    @Test
    void completesSuccessfullyDelegatingToExportClient() {
        when(exportJobService.tryStartRunning(jobId)).thenReturn(true);
        when(exportJobService.findById(jobId)).thenReturn(Optional.of(pendingJob()));
        when(snapshotResolver.resolve(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"), any(), any()))
                .thenReturn(new RevisionSnapshotResolver.Resolution(List.of(constituent()), 777L));
        when(exportClient.export(eq(instrumentId.toString()), eq("1m"), any(), any(), eq(777L),
                org.mockito.ArgumentMatchers.anyInt(), eq("exports/" + jobId + ".parquet")))
                .thenReturn(new ParquetExportOutcome("exports/" + jobId + ".parquet", 200, 4096, false, 777L, "https://x/y"));

        executionService.executeAsync(jobId);

        verify(exportJobService).complete(eq(jobId), eq("exports/" + jobId + ".parquet"), eq(777L),
                eq(200L), eq(4096L), eq(false), eq("https://x/y"), any());
    }

    @Test
    void failsJobWhenSubprocessDoesNotHonorPin() {
        when(exportJobService.tryStartRunning(jobId)).thenReturn(true);
        when(exportJobService.findById(jobId)).thenReturn(Optional.of(pendingJob()));
        when(snapshotResolver.resolve(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"), any(), any()))
                .thenReturn(new RevisionSnapshotResolver.Resolution(List.of(constituent()), 777L));
        when(exportClient.export(eq(instrumentId.toString()), eq("1m"), any(), any(), eq(777L),
                org.mockito.ArgumentMatchers.anyInt(), anyString()))
                .thenReturn(new ParquetExportOutcome("key", 1, 1, false, 999L, "https://x/y"));

        executionService.executeAsync(jobId);

        verify(exportJobService).fail(eq(jobId), anyString());
        verify(exportJobService, never()).complete(any(), any(), any(), anyLong(), anyLong(), anyBoolean(), any(), any());
    }

    @Test
    void failsJobWhenExportClientThrows() {
        when(exportJobService.tryStartRunning(jobId)).thenReturn(true);
        when(exportJobService.findById(jobId)).thenReturn(Optional.of(pendingJob()));
        when(snapshotResolver.resolve(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"), any(), any()))
                .thenReturn(new RevisionSnapshotResolver.Resolution(List.of(constituent()), 777L));
        when(exportClient.export(eq(instrumentId.toString()), eq("1m"), any(), any(), eq(777L),
                org.mockito.ArgumentMatchers.anyInt(), anyString()))
                .thenThrow(new ParquetExportFailedException("boom"));

        executionService.executeAsync(jobId);

        verify(exportJobService).fail(eq(jobId), eq("boom"));
    }
}
