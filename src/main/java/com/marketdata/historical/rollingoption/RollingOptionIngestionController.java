package com.marketdata.historical.rollingoption;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import jakarta.validation.Valid;

import java.util.UUID;

/**
 * REST endpoints for Dhan ATM-relative rolling-option historical ingestion jobs (Batch 4 /
 * Task 2.2), mirroring {@code HistoricalController}'s submit/status/resume/cancel conventions
 * under a dedicated {@code /rolling-options} path distinct from the exact-contract
 * {@code /backfill} endpoints.
 */
@RestController
@RequestMapping("/api/v1/historical/rolling-options")
public class RollingOptionIngestionController {

    private final RollingOptionIngestionCoordinator coordinator;
    private final RollingOptionIngestionRepository repository;

    public RollingOptionIngestionController(
            RollingOptionIngestionCoordinator coordinator,
            RollingOptionIngestionRepository repository
    ) {
        this.coordinator = coordinator;
        this.repository = repository;
    }

    @PostMapping
    public ResponseEntity<UUID> submitJob(@RequestBody @Valid RollingOptionIngestionRequestDto request) {
        UUID jobId = coordinator.submitJob(request.toDomain());
        return ResponseEntity.accepted().body(jobId);
    }

    @GetMapping("/jobs/{jobId}")
    public ResponseEntity<RollingOptionIngestionStatusResponseDto> getJobStatus(@PathVariable UUID jobId) {
        RollingOptionIngestionJob job = repository.findJobById(jobId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Rolling-option ingestion job not found: " + jobId));
        return ResponseEntity.ok(RollingOptionIngestionStatusResponseDto.from(job));
    }

    @PostMapping("/jobs/{jobId}/resume")
    public ResponseEntity<Void> resumeJob(@PathVariable UUID jobId) {
        if (!coordinator.resumeJob(jobId)) {
            return ResponseEntity.status(409).build();
        }
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/jobs/{jobId}/cancel")
    public ResponseEntity<Void> cancelJob(@PathVariable UUID jobId) {
        if (!coordinator.cancelJob(jobId)) {
            return ResponseEntity.status(409).build();
        }
        return ResponseEntity.accepted().build();
    }
}
