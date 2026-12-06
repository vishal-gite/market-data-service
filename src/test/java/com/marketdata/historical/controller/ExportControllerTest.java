package com.marketdata.historical.controller;

import com.marketdata.historical.controller.dto.CreateExportRequestDto;
import com.marketdata.historical.controller.dto.ExportJobStatusResponseDto;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dataset.RevisionCompletenessStatus;
import com.marketdata.historical.dataset.ResearchDataset;
import com.marketdata.historical.dataset.ResearchDatasetRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.dataset.RevisionStatus;
import com.marketdata.historical.export.ExportJob;
import com.marketdata.historical.export.ExportJobExecutionService;
import com.marketdata.historical.export.ExportJobService;
import com.marketdata.historical.export.ExportJobStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExportControllerTest {

    private ResearchDatasetRepository datasetRepository;
    private ResearchDatasetRevisionRepository revisionRepository;
    private ExportJobService exportJobService;
    private ExportJobExecutionService executionService;
    private ExportController controller;

    private final UUID datasetId = UUID.randomUUID();
    private final UUID revisionId = UUID.randomUUID();
    private final Instant from = Instant.parse("2024-01-01T00:00:00Z");
    private final Instant to = Instant.parse("2024-01-02T00:00:00Z");

    @BeforeEach
    void setUp() {
        datasetRepository = mock(ResearchDatasetRepository.class);
        revisionRepository = mock(ResearchDatasetRevisionRepository.class);
        exportJobService = mock(ExportJobService.class);
        executionService = mock(ExportJobExecutionService.class);
        controller = new ExportController(datasetRepository, revisionRepository, exportJobService, executionService);

        when(datasetRepository.findById(datasetId)).thenReturn(Optional.of(sampleDataset()));
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(publishedRevision()));
    }

    @Test
    void requestExportRejectsFromNotBeforeTo() {
        CreateExportRequestDto request = new CreateExportRequestDto(UUID.randomUUID(), "1m", to, from, null);

        assertThrows(InvalidHistoricalRequestException.class,
                () -> controller.requestExport(datasetId, revisionId, request));
    }

    @Test
    void requestExportRejectsUnpublishedRevision() {
        when(revisionRepository.findById(revisionId)).thenReturn(Optional.of(draftRevision()));
        CreateExportRequestDto request = new CreateExportRequestDto(UUID.randomUUID(), "1m", from, to, null);

        assertThrows(InvalidHistoricalRequestException.class,
                () -> controller.requestExport(datasetId, revisionId, request));
    }

    @Test
    void requestExportRejectsUnknownDataset() {
        when(datasetRepository.findById(datasetId)).thenReturn(Optional.empty());
        CreateExportRequestDto request = new CreateExportRequestDto(UUID.randomUUID(), "1m", from, to, null);

        assertThrows(HistoricalJobNotFoundException.class,
                () -> controller.requestExport(datasetId, revisionId, request));
    }

    @Test
    void requestExportSubmitsAndTriggersExecutionForNewPendingJob() {
        UUID instrumentId = UUID.randomUUID();
        CreateExportRequestDto request = new CreateExportRequestDto(instrumentId, "1m", from, to, "caller-key");
        ExportJob job = pendingJob(instrumentId, "caller-key");
        when(exportJobService.submitOrReturnExisting(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"),
                eq(from), eq(to), eq("caller-key"))).thenReturn(job);

        ResponseEntity<ExportJobStatusResponseDto> response = controller.requestExport(datasetId, revisionId, request);

        assertEquals(HttpStatus.ACCEPTED, response.getStatusCode());
        verify(executionService).executeAsync(job.id());
    }

    @Test
    void requestExportDoesNotReTriggerExecutionForAlreadyRunningJob() {
        UUID instrumentId = UUID.randomUUID();
        CreateExportRequestDto request = new CreateExportRequestDto(instrumentId, "1m", from, to, "caller-key");
        ExportJob job = runningJob(instrumentId, "caller-key");
        when(exportJobService.submitOrReturnExisting(any(), any(), any(), anyString(), any(), any(), anyString()))
                .thenReturn(job);

        controller.requestExport(datasetId, revisionId, request);

        verify(executionService, never()).executeAsync(any());
    }

    @Test
    void requestExportDerivesIdempotencyKeyWhenCallerOmitsOne() {
        UUID instrumentId = UUID.randomUUID();
        CreateExportRequestDto request = new CreateExportRequestDto(instrumentId, "1m", from, to, null);
        ExportJob job = pendingJob(instrumentId, "export-derived");
        when(exportJobService.submitOrReturnExisting(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"),
                eq(from), eq(to), argThat(key -> key != null && key.startsWith("export-")))).thenReturn(job);

        controller.requestExport(datasetId, revisionId, request);

        verify(exportJobService).submitOrReturnExisting(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"),
                eq(from), eq(to), argThat(key -> key != null && key.startsWith("export-")));
    }

    @Test
    void getExportStatusReturnsJobWhenOwnedByRevision() {
        UUID instrumentId = UUID.randomUUID();
        ExportJob job = pendingJob(instrumentId, "key-1");
        when(exportJobService.findById(job.id())).thenReturn(Optional.of(job));

        ResponseEntity<ExportJobStatusResponseDto> response =
                controller.getExportStatus(datasetId, revisionId, job.id());

        assertEquals(HttpStatus.OK, response.getStatusCode());
    }

    @Test
    void getExportStatusThrowsWhenJobBelongsToDifferentRevision() {
        UUID instrumentId = UUID.randomUUID();
        ExportJob job = new ExportJob(UUID.randomUUID(), datasetId, UUID.randomUUID(), instrumentId, "1m",
                from, to, ExportJobStatus.PENDING, "key-1", null, null, null, null, null, null, null, null,
                Instant.now(), null, null);
        when(exportJobService.findById(job.id())).thenReturn(Optional.of(job));

        assertThrows(HistoricalJobNotFoundException.class,
                () -> controller.getExportStatus(datasetId, revisionId, job.id()));
    }

    @Test
    void getExportStatusThrowsWhenJobNotFound() {
        UUID exportJobId = UUID.randomUUID();
        when(exportJobService.findById(exportJobId)).thenReturn(Optional.empty());

        assertThrows(HistoricalJobNotFoundException.class,
                () -> controller.getExportStatus(datasetId, revisionId, exportJobId));
    }

    private ExportJob pendingJob(UUID instrumentId, String idempotencyKey) {
        return new ExportJob(UUID.randomUUID(), datasetId, revisionId, instrumentId, "1m", from, to,
                ExportJobStatus.PENDING, idempotencyKey, null, null, null, null, null, null, null, null,
                Instant.now(), null, null);
    }

    private ExportJob runningJob(UUID instrumentId, String idempotencyKey) {
        return new ExportJob(UUID.randomUUID(), datasetId, revisionId, instrumentId, "1m", from, to,
                ExportJobStatus.RUNNING, idempotencyKey, null, null, null, null, null, null, null, null,
                Instant.now(), Instant.now(), null);
    }

    private ResearchDataset sampleDataset() {
        return new ResearchDataset(datasetId, "dataset-key", Map.of(), List.of("1m"), "KITE", Instant.now(), 1);
    }

    private ResearchDatasetRevision publishedRevision() {
        return new ResearchDatasetRevision(revisionId, datasetId, 1, 1, from, to,
                RevisionCompletenessStatus.COMPLETE, "hash", RevisionStatus.PUBLISHED, UUID.randomUUID(),
                Instant.now(), Instant.now());
    }

    private ResearchDatasetRevision draftRevision() {
        return new ResearchDatasetRevision(revisionId, datasetId, 1, 1, from, to,
                RevisionCompletenessStatus.COMPLETE, "hash", RevisionStatus.PENDING, UUID.randomUUID(),
                Instant.now(), null);
    }
}
