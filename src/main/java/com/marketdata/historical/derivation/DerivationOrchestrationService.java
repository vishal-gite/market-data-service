package com.marketdata.historical.derivation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobService;
import com.marketdata.historical.dataset.ProcessingJobType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;

/**
 * Builds a batch of {@link DerivationTaskSpecDto} for a requested instrument/date-range/
 * timeframe scope, de-duplicates against an already in-flight or already-completed batch via
 * {@link DatasetProcessingJobService#startOrResume}, and submits new batches to the Flink
 * session cluster via {@link FlinkRestClient} — the p52-flink-orchestration "submission" half
 * of {@code docs/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md}. The companion "status
 * polling" half is {@link DerivationJobStatusPoller}.
 */
@Service
public class DerivationOrchestrationService {

    private static final Logger log = LoggerFactory.getLogger(DerivationOrchestrationService.class);

    private final DerivationSessionBoundaryResolver sessionBoundaryResolver;
    private final FlinkRestClient flinkRestClient;
    private final DatasetProcessingJobService processingJobService;
    private final ObjectMapper objectMapper;
    private final IcebergSnapshotInspectorClient snapshotInspectorClient;
    private final String resultsDir;

    public DerivationOrchestrationService(
            DerivationSessionBoundaryResolver sessionBoundaryResolver,
            FlinkRestClient flinkRestClient,
            DatasetProcessingJobService processingJobService,
            ObjectMapper objectMapper,
            IcebergSnapshotInspectorClient snapshotInspectorClient,
            @org.springframework.beans.factory.annotation.Value(
                    "${marketdata.historical.derivation.flink.results-dir:./flink-derivation-results}") String resultsDir
    ) {
        this.sessionBoundaryResolver = sessionBoundaryResolver;
        this.flinkRestClient = flinkRestClient;
        this.processingJobService = processingJobService;
        this.objectMapper = objectMapper;
        this.snapshotInspectorClient = snapshotInspectorClient;
        this.resultsDir = resultsDir.endsWith("/") ? resultsDir.substring(0, resultsDir.length() - 1) : resultsDir;
    }

    /**
     * Submits one bounded derivation batch covering {@code [fromDate, toDate]} (inclusive) for
     * the given instruments/timeframes/segment. Non-trading dates are silently skipped (no task
     * emitted). If an identical batch (same scope) is already {@code RUNNING} or {@code
     * COMPLETED}, this is a safe no-op that returns the existing job unchanged — duplicate
     * submission prevention per rem-4/{@code FLINK_EXECUTION_AND_RECOVERY.md} section 4.
     *
     * @throws IllegalStateException if the scope resolves to zero tasks (e.g. the whole range is
     *         non-trading days) — callers should validate the range before calling this.
     */
    public DatasetProcessingJob submitDerivationBatch(List<String> canonicalInstrumentIds, String provider,
            LocalDate fromDate, LocalDate toDate, MarketSegment segment, List<String> targetTimeFrameCodes) {
        List<DerivationTaskSpecDto> tasks = buildTasks(canonicalInstrumentIds, provider, fromDate, toDate, segment,
                targetTimeFrameCodes);
        if (tasks.isEmpty()) {
            throw new IllegalStateException(
                    "Derivation batch scope [" + fromDate + ".." + toDate + "] for " + canonicalInstrumentIds
                            + " resolved to zero trading-day tasks");
        }

        String idempotencyKey = computeIdempotencyKey(tasks);
        DatasetProcessingJob job = processingJobService.startOrResume(ProcessingJobType.TIMEFRAME_DERIVATION, null,
                idempotencyKey);

        if (job.flinkJobId() != null) {
            log.info("Derivation batch {} already submitted as Flink job {}; skipping resubmission.",
                    idempotencyKey, job.flinkJobId());
            return job;
        }

        try {
            // Task 1.9: capture the table's current snapshot id BEFORE submission (retained as
            // supplementary diagnostic context only -- see item 4 correction below for why this
            // is no longer the primary completion-evidence signal).
            Long preSubmissionSnapshotId = snapshotInspectorClient.currentSnapshotId().orElse(null);
            processingJobService.recordPreSubmissionSnapshot(job.id(), preSubmissionSnapshotId);

            // Part 1 residual remediation (item 4): a per-job results file is the job-specific
            // commit evidence DerivationJobStatusPoller verifies against, replacing the previous
            // global snapshot-id diff (which could not distinguish this job's own commits from
            // any unrelated concurrent Iceberg commit).
            String resultsFilePath = resultsDir + "/" + job.id() + ".jsonl";
            processingJobService.recordResultsFile(job.id(), tasks.size(), resultsFilePath);

            String tasksJson = objectMapper.writeValueAsString(tasks);
            String jobName = deterministicFlinkJobName(job.id());
            // Part 1 residual remediation (item 6): the durable "attempted" marker is recorded
            // strictly before the HTTP call below, so a crash/timeout losing this call's
            // response is distinguishable (by the recovery scheduler) from a crash that never
            // reached this point at all.
            processingJobService.recordSubmissionAttempted(job.id());
            String flinkJobId;
            try {
                flinkJobId = flinkRestClient.submitJob(tasksJson, resultsFilePath, jobName);
            } catch (IOException | InterruptedException | FlinkRestClient.FlinkSubmissionException submitFailure) {
                if (submitFailure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                // The HTTP call itself failed/timed out, but Flink may still have received and
                // accepted the request before the failure (e.g. a client-side read timeout after
                // the server already started the job). Reconcile by the deterministic name
                // before concluding this submission genuinely never reached Flink.
                Optional<String> reconciled = flinkRestClient.findJobIdByName(jobName);
                if (reconciled.isEmpty()) {
                    throw submitFailure;
                }
                log.warn("Derivation batch {} submission HTTP call failed ({}), but Flink already has a job "
                                + "named {} (id={}); adopting it instead of treating this as a failed submission.",
                        idempotencyKey, submitFailure.getMessage(), jobName, reconciled.get());
                flinkJobId = reconciled.get();
            }
            processingJobService.recordFlinkJobId(job.id(), flinkJobId);
            log.info("Submitted derivation batch {} ({} tasks) as Flink job {} (preSubmissionIcebergSnapshotId={}, "
                            + "resultsFile={})",
                    idempotencyKey, tasks.size(), flinkJobId, preSubmissionSnapshotId, resultsFilePath);
        } catch (IOException | InterruptedException | FlinkRestClient.FlinkSubmissionException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String reason = "Flink submission failed: " + e.getMessage();
            log.error("Derivation batch {} submission failed: {}", idempotencyKey, reason, e);
            processingJobService.fail(job.id(), reason);
            throw new DerivationSubmissionException(reason, e);
        }
        return job;
    }

    private List<DerivationTaskSpecDto> buildTasks(List<String> canonicalInstrumentIds, String provider,
            LocalDate fromDate, LocalDate toDate, MarketSegment segment, List<String> targetTimeFrameCodes) {
        List<DerivationTaskSpecDto> tasks = new ArrayList<>();
        for (String instrumentId : canonicalInstrumentIds) {
            for (LocalDate date = fromDate; !date.isAfter(toDate); date = date.plusDays(1)) {
                Optional<DerivationSessionBoundaryResolver.SessionBoundary> boundary =
                        sessionBoundaryResolver.resolve(date, segment);
                if (boundary.isEmpty()) {
                    continue;
                }
                tasks.add(new DerivationTaskSpecDto(instrumentId, provider, date.toString(),
                        boundary.get().sessionStart(), boundary.get().sessionEnd(), targetTimeFrameCodes));
            }
        }
        return tasks;
    }

    /** Deterministic across repeated calls with the same scope (independent of task list
     * ordering instability) so that resubmission attempts after an app restart resolve to the
     * same {@code dataset_processing_jobs} row rather than creating a duplicate. */
    private static String computeIdempotencyKey(List<DerivationTaskSpecDto> tasks) {
        List<String> operationIds = tasks.stream().map(DerivationTaskSpecDto::operationId).sorted().toList();
        String joined = String.join("|", operationIds);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(joined.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return "derivation:" + Base64.getUrlEncoder().withoutPadding().encodeToString(hash);
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is guaranteed available on every JDK distribution; this branch is unreachable.
            throw new IllegalStateException(e);
        }
    }

    /**
     * The Flink job name this job's batch is (or will be) submitted under -- stable for the
     * life of the {@code dataset_processing_jobs} row, since it is derived purely from the
     * row's own id (Part 1 residual remediation item 6). Shared with {@link
     * DerivationJobRecoveryScheduler}, which reconciles by this same name when a stuck job has
     * no recorded {@code flink_job_id} but a non-null {@code submission_attempted_at}.
     */
    static String deterministicFlinkJobName(java.util.UUID processingJobId) {
        return "dataset-derivation-" + processingJobId;
    }

    public static final class DerivationSubmissionException extends RuntimeException {
        public DerivationSubmissionException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
