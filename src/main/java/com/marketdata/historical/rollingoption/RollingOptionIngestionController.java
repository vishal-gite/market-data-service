package com.marketdata.historical.rollingoption;

import com.marketdata.historical.controller.dto.PageResponseDto;
import com.marketdata.historical.controller.dto.RollingOptionHistoricalQueryResponseDto;
import com.marketdata.historical.controller.dto.RollingOptionObservationResponseDto;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.historical.query.RollingOptionHistoricalQueryOutcome;
import com.marketdata.historical.query.RollingOptionHistoricalQueryService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import jakarta.validation.Valid;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * REST endpoints for Dhan ATM-relative rolling-option historical ingestion jobs (Batch 4 /
 * Task 2.2), mirroring {@code HistoricalController}'s submit/status/resume/cancel conventions
 * under a dedicated {@code /rolling-options} path distinct from the exact-contract
 * {@code /backfill} endpoints.
 *
 * <p>Part 5 (Prompt 5 of 5) / D1, closes KI-59: also exposes {@code GET .../data}, a bounded
 * historical query/export endpoint over archived {@code historical.rolling_option_observations}
 * data, mirroring {@code ResearchDatasetController}'s {@code .../data} pagination conventions --
 * deliberately without a revision-publication/pinning layer (see {@code
 * RollingOptionHistoricalQueryService}'s javadoc for why).
 */
@RestController
@RequestMapping("/api/v1/historical/rolling-options")
public class RollingOptionIngestionController {

    private static final int DEFAULT_PAGE_SIZE = 50;
    private static final int MAX_PAGE_SIZE = 200;
    private static final int MAX_QUERY_ROWS = 10000;

    private final RollingOptionIngestionCoordinator coordinator;
    private final RollingOptionIngestionRepository repository;
    private final RollingOptionHistoricalQueryService queryService;

    public RollingOptionIngestionController(
            RollingOptionIngestionCoordinator coordinator,
            RollingOptionIngestionRepository repository,
            RollingOptionHistoricalQueryService queryService
    ) {
        this.coordinator = coordinator;
        this.repository = repository;
        this.queryService = queryService;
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

    /**
     * Part 5 (Prompt 5 of 5) / D1, closes KI-59: bounded historical query/export over archived
     * rolling-option observations for one series (identified by the same tuple that defines a
     * rolling series -- see {@link RollingOptionIdentity#computeRollingSeriesId}), narrowed by an
     * ISO-8601 {@code from}/{@code to} range (exclusive upper bound) and paginated over the
     * already row-capped ({@value #MAX_QUERY_ROWS}) bounded result. {@code resolvedSnapshotId} is
     * the table's current snapshot id at scan time -- reported for transparency only, since no
     * revision-publication/pinning layer exists for rolling-option data.
     */
    @GetMapping("/data")
    public ResponseEntity<RollingOptionHistoricalQueryResponseDto> queryHistoricalData(
            @RequestParam String provider,
            @RequestParam String underlyingSecurityId,
            @RequestParam String exchangeSegment,
            @RequestParam String instrumentType,
            @RequestParam RollingOptionExpiryFlag expiryFlag,
            @RequestParam int expiryCode,
            @RequestParam String strike,
            @RequestParam OptionType optionType,
            @RequestParam int intervalMinutes,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "" + DEFAULT_PAGE_SIZE) int size
    ) {
        int validatedSize = validateSize(size);
        validatePage(page);
        RollingOptionHistoricalQueryOutcome outcome = queryService.query(
                provider, underlyingSecurityId, exchangeSegment, instrumentType, expiryFlag, expiryCode,
                strike, optionType, intervalMinutes, from, to, null, MAX_QUERY_ROWS);

        List<RollingOptionObservationResponseDto> all = outcome.rows().stream()
                .map(RollingOptionObservationResponseDto::from).toList();
        List<RollingOptionObservationResponseDto> pageItems = paginate(all, page, validatedSize);
        PageResponseDto<RollingOptionObservationResponseDto> pageResponse =
                PageResponseDto.of(pageItems, page, validatedSize, all.size());
        return ResponseEntity.ok(new RollingOptionHistoricalQueryResponseDto(
                pageResponse, outcome.resolvedSnapshotId(), outcome.truncated()));
    }

    private static <T> List<T> paginate(List<T> all, int page, int size) {
        int from = Math.min(page * size, all.size());
        int to = Math.min(from + size, all.size());
        return all.subList(from, to);
    }

    private static int validateSize(int size) {
        if (size <= 0 || size > MAX_PAGE_SIZE) {
            throw new InvalidHistoricalRequestException(
                    "size must be between 1 and " + MAX_PAGE_SIZE + ", got " + size);
        }
        return size;
    }

    private static void validatePage(int page) {
        if (page < 0) {
            throw new InvalidHistoricalRequestException("page must be >= 0, got " + page);
        }
    }
}
