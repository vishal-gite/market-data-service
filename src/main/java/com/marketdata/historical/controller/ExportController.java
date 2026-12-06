package com.marketdata.historical.controller;

import com.marketdata.historical.controller.dto.CreateExportRequestDto;
import com.marketdata.historical.controller.dto.ExportJobStatusResponseDto;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dataset.ResearchDatasetRepository;
import com.marketdata.historical.dataset.ResearchDatasetRevision;
import com.marketdata.historical.dataset.ResearchDatasetRevisionRepository;
import com.marketdata.historical.dataset.RevisionStatus;
import com.marketdata.historical.export.ExportJob;
import com.marketdata.historical.export.ExportJobExecutionService;
import com.marketdata.historical.export.ExportJobService;
import com.marketdata.historical.export.ExportJobStatus;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

/**
 * Batch 5.6 asynchronous Parquet export: request/status API over {@link ExportJobService}/
 * {@link ExportJobExecutionService}. Authentication is already enforced globally (see {@code
 * WebSecurityConfig}). Kept as its own controller (not folded into {@code
 * ResearchDatasetController}) per the mandate's "export request API" being a distinct concern
 * from the read-only dataset/revision/query endpoints.
 */
@RestController
@RequestMapping("/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/exports")
public class ExportController {

    private final ResearchDatasetRepository datasetRepository;
    private final ResearchDatasetRevisionRepository revisionRepository;
    private final ExportJobService exportJobService;
    private final ExportJobExecutionService executionService;

    public ExportController(
            ResearchDatasetRepository datasetRepository,
            ResearchDatasetRevisionRepository revisionRepository,
            ExportJobService exportJobService,
            ExportJobExecutionService executionService
    ) {
        this.datasetRepository = datasetRepository;
        this.revisionRepository = revisionRepository;
        this.exportJobService = exportJobService;
        this.executionService = executionService;
    }

    @PostMapping
    public ResponseEntity<ExportJobStatusResponseDto> requestExport(
            @PathVariable UUID datasetId, @PathVariable UUID revisionId,
            @RequestBody @Valid CreateExportRequestDto request
    ) {
        if (!request.from().isBefore(request.to())) {
            throw new InvalidHistoricalRequestException("from must be strictly before to");
        }
        ResearchDatasetRevision revision = requireRevision(datasetId, revisionId);
        if (revision.status() != RevisionStatus.PUBLISHED) {
            throw new InvalidHistoricalRequestException(
                    "Revision " + revisionId + " is not yet published; cannot export an in-progress revision.");
        }

        String idempotencyKey = request.idempotencyKey() != null && !request.idempotencyKey().isBlank()
                ? request.idempotencyKey()
                : deriveIdempotencyKey(revisionId, request);

        ExportJob job = exportJobService.submitOrReturnExisting(
                datasetId, revisionId, request.canonicalInstrumentId(), request.timeframe(),
                request.from(), request.to(), idempotencyKey);

        if (job.status() == ExportJobStatus.PENDING) {
            executionService.executeAsync(job.id());
        }
        return ResponseEntity.accepted().body(ExportJobStatusResponseDto.from(job));
    }

    @GetMapping("/{exportJobId}")
    public ResponseEntity<ExportJobStatusResponseDto> getExportStatus(
            @PathVariable UUID datasetId, @PathVariable UUID revisionId, @PathVariable UUID exportJobId
    ) {
        requireRevision(datasetId, revisionId);
        ExportJob job = exportJobService.findById(exportJobId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Export job not found: " + exportJobId));
        if (!job.researchDatasetRevisionId().equals(revisionId) || !job.researchDatasetId().equals(datasetId)) {
            throw new HistoricalJobNotFoundException(
                    "Export job " + exportJobId + " does not belong to revision " + revisionId);
        }
        return ResponseEntity.ok(ExportJobStatusResponseDto.from(job));
    }

    private ResearchDatasetRevision requireRevision(UUID datasetId, UUID revisionId) {
        datasetRepository.findById(datasetId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset not found: " + datasetId));
        ResearchDatasetRevision revision = revisionRepository.findById(revisionId)
                .orElseThrow(() -> new HistoricalJobNotFoundException("Research dataset revision not found: " + revisionId));
        if (!revision.researchDatasetId().equals(datasetId)) {
            throw new HistoricalJobNotFoundException(
                    "Research dataset revision " + revisionId + " does not belong to dataset " + datasetId);
        }
        return revision;
    }

    /** Deterministic so identical repeated requests (same scope, no explicit key) return the
     * same job rather than spawning duplicate exports. */
    private static String deriveIdempotencyKey(UUID revisionId, CreateExportRequestDto request) {
        String raw = revisionId + "|" + request.canonicalInstrumentId() + "|" + request.timeframe()
                + "|" + request.from() + "|" + request.to();
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(raw.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return "export-" + HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
