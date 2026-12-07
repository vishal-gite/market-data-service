package com.marketdata.historical.derivation;

import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobService;
import com.marketdata.historical.dataset.DatasetProcessingJobTaskRepository;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Polls the Flink REST API for every in-flight {@code TIMEFRAME_DERIVATION} job (tracked via
 * {@code dataset_processing_jobs.flink_job_id}), and on reaching a terminal state reconciles the
 * outcome: {@code FAILED}/{@code CANCELED} marks it {@code FAILED}; {@code NOT_FOUND} is left
 * alone (not retried automatically — the JobManager having "forgotten" a job id it issued is an
 * anomaly requiring operator judgment, not an automatic failure, since the job may in fact have
 * committed successfully before being evicted from Flink's in-memory history).
 *
 * <p><b>Part 1 residual remediation (item 4):</b> {@code FINISHED} no longer trusts a global
 * pre/post Iceberg snapshot-id diff as "proof" of this job's own output (an unrelated concurrent
 * commit -- another derivation job, a correction reconciliation, or compaction -- could satisfy
 * that heuristic without this job having committed anything, and a genuine per-task failure
 * inside the Flink job graph is intentionally swallowed rather than thrown, by design, so it
 * never shows up as Flink-level FAILED). Instead, {@link #onFinished} reads the job-specific
 * results file recorded at submission time ({@code dataset_processing_jobs.results_file_path},
 * one JSON line per submitted task, written only after that task's own {@code
 * IcebergRowDeltaWriter.replace()} call actually committed or after recording its own failure)
 * and requires: the file to exist and be fully readable, its line count to equal {@code
 * expected_task_count}, and zero lines reporting an error. A task reporting zero produced
 * candles with no error is a legitimate empty result (no authoritative input for that
 * instrument/date), not a failure.</p>
 *
 * <p>Survives application restarts: on each sweep this simply re-queries
 * {@code findRunningWithFlinkJobId}, so a job submitted before a restart is picked back up with
 * no separate restart-recovery code path needed.</p>
 *
 * <p>Batch 5.3: also doubles as the stale-partition reconciliation point. If a terminal job was
 * submitted on behalf of a {@link StalePartitionReprocessingScheduler} claim (looked up via
 * {@link StalePartitionReprocessingLinkRepository}), {@code FINISHED} calls {@code
 * StaleCandlePartitionService#reconcile} (which itself handles the "a newer correction arrived
 * mid-flight" race by releasing the partition back to {@code PENDING_REPROCESS} instead of
 * marking it reconciled) and any other terminal outcome calls {@code abandonReprocessing} so the
 * partition is retried rather than left stuck {@code REPROCESSING} forever.</p>
 */
@Component
public class DerivationJobStatusPoller {

    private static final Logger log = LoggerFactory.getLogger(DerivationJobStatusPoller.class);

    private final DatasetProcessingJobService processingJobService;
    private final FlinkRestClient flinkRestClient;
    private final IcebergSnapshotInspectorClient snapshotInspectorClient;
    private final DatasetProcessingJobTaskRepository taskRepository;
    private final StalePartitionReprocessingLinkRepository stalePartitionLinkRepository;
    private final StaleCandlePartitionService staleCandlePartitionService;
    private final HistoricalProcessingMetrics metrics;
    private final com.fasterxml.jackson.databind.ObjectMapper objectMapper;

    public DerivationJobStatusPoller(
            DatasetProcessingJobService processingJobService,
            FlinkRestClient flinkRestClient,
            IcebergSnapshotInspectorClient snapshotInspectorClient,
            DatasetProcessingJobTaskRepository taskRepository,
            StalePartitionReprocessingLinkRepository stalePartitionLinkRepository,
            StaleCandlePartitionService staleCandlePartitionService,
            HistoricalProcessingMetrics metrics,
            com.fasterxml.jackson.databind.ObjectMapper objectMapper
    ) {
        this.processingJobService = processingJobService;
        this.flinkRestClient = flinkRestClient;
        this.snapshotInspectorClient = snapshotInspectorClient;
        this.taskRepository = taskRepository;
        this.stalePartitionLinkRepository = stalePartitionLinkRepository;
        this.staleCandlePartitionService = staleCandlePartitionService;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.derivation.flink.poll-interval-ms:15000}")
    public void pollRunningDerivationJobs() {
        List<DatasetProcessingJob> running = processingJobService.findRunningWithFlinkJobId(
                ProcessingJobType.TIMEFRAME_DERIVATION);
        if (running.isEmpty()) {
            return;
        }
        for (DatasetProcessingJob job : running) {
            try {
                pollOne(job);
            } catch (RuntimeException e) {
                log.error("Unexpected error polling derivation job {} (flinkJobId={}): {}",
                        job.id(), job.flinkJobId(), e.getMessage(), e);
            }
        }
    }

    private void pollOne(DatasetProcessingJob job) {
        FlinkJobState state;
        try {
            state = flinkRestClient.pollStatus(job.flinkJobId());
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("Flink status poll for job {} (flinkJobId={}) failed; will retry next sweep: {}",
                    job.id(), job.flinkJobId(), e.getMessage());
            return;
        }

        switch (state) {
            case RUNNING -> log.debug("Derivation job {} (flinkJobId={}) still running.", job.id(), job.flinkJobId());
            case FINISHED -> onFinished(job);
            case FAILED -> onTerminalFailure(job, "Flink job " + job.flinkJobId() + " reported FAILED");
            case CANCELED -> onTerminalFailure(job, "Flink job " + job.flinkJobId() + " was CANCELED");
            case NOT_FOUND -> log.warn(
                    "Flink job {} for derivation task {} returned HTTP 404 (JobManager has no record of it); "
                            + "leaving RUNNING for manual/snapshot-based reconciliation.", job.flinkJobId(), job.id());
            case UNKNOWN -> log.warn("Flink job {} for derivation task {} returned an unrecognized state.",
                    job.flinkJobId(), job.id());
        }
    }

    /**
     * Marks the job {@code FAILED} and releases any linked stale-partition claim for retry.
     * Package-visible so {@link DerivationJobRecoveryScheduler} can reuse the same reconciliation
     * logic when reclaiming a job stuck {@code RUNNING} without ever reaching Flink (Task 1.10).
     */
    void onTerminalFailure(DatasetProcessingJob job, String reason) {
        processingJobService.fail(job.id(), reason);
        metrics.recordDerivationOutcome("FAILED");
        stalePartitionLinkRepository.findByProcessingJobId(job.id()).ifPresent(link ->
                staleCandlePartitionService.abandonReprocessing(link.instrumentToken(), link.tradingDate(),
                        link.timeframe()));
    }

    private void onFinished(DatasetProcessingJob job) {
        VerificationOutcome verification = verifyOutputCommitted(job);
        if (!verification.committed()) {
            log.error("Derivation job {} (flinkJobId={}) reported FINISHED but output commit verification "
                            + "failed: {}", job.id(), job.flinkJobId(), verification.reason());
            onTerminalFailure(job, "Flink job " + job.flinkJobId() + " reported FINISHED but "
                    + verification.reason());
            return;
        }

        // Batch 3 / R1.06: operationIds this job's own execution actually wrote NEW Iceberg rows
        // for (producedCandleCount > 0) -- tasks with a legitimate zero-candle empty result or a
        // skippedAlreadyCommitted=true result (whose row, if any, was committed by some earlier
        // job run, possibly before this job's own preSubmissionIcebergSnapshotId baseline) are
        // deliberately excluded, since bounding the snapshot walk to "after this job's baseline"
        // would never find evidence for a row committed before it.
        List<String> operationIdsRequiringConfirmation = verification.resultLines() == null
                ? List.of()
                : verification.resultLines().stream()
                        .filter(r -> r.getProducedCandleCount() > 0 && r.getOperationId() != null)
                        .map(DerivationTaskResultLine::getOperationId)
                        .toList();

        if (operationIdsRequiringConfirmation.isEmpty()) {
            // Either a legacy results file with no operationId field, or every task was a
            // legitimate empty/already-committed result -- fall back to the pre-R1.06 global
            // current-snapshot-id recording (best-effort diagnostic only, never required for
            // completion in this branch since there is nothing new for this job to prove).
            Optional<Long> snapshotId = snapshotInspectorClient.currentSnapshotId();
            snapshotId.ifPresentOrElse(
                    id -> processingJobService.recordProducedSnapshot(job.id(), id),
                    () -> log.warn("Derivation job {} (flinkJobId={}) FINISHED but no Iceberg snapshot could be "
                            + "resolved; completing without a recorded snapshot id.", job.id(), job.flinkJobId()));
            completeJob(job, snapshotId.orElse(null), verification);
            return;
        }

        Optional<Long> resolvedSnapshotId = snapshotInspectorClient.resolveJobSnapshot(
                operationIdsRequiringConfirmation, job.preSubmissionIcebergSnapshotId());
        if (resolvedSnapshotId.isEmpty()) {
            // Not yet confirmed: either the inspector jar/subprocess is unavailable, or not every
            // task's output is visible yet in Iceberg (e.g. a slow/async commit). Leave the job
            // RUNNING for the next scheduled sweep rather than completing without evidence or
            // failing a job that may simply need another poll cycle -- mirrors the existing
            // NOT_FOUND handling precedent in pollOne's switch above.
            log.warn("Derivation job {} (flinkJobId={}) reported FINISHED and {} task(s) require Iceberg "
                            + "commit confirmation, but no snapshot could yet be resolved covering all of them; "
                            + "leaving RUNNING for the next poll sweep (if this persists, investigate manually).",
                    job.id(), job.flinkJobId(), operationIdsRequiringConfirmation.size());
            return;
        }
        processingJobService.recordProducedSnapshot(job.id(), resolvedSnapshotId.get());
        completeJob(job, resolvedSnapshotId.get(), verification);
    }

    private void completeJob(DatasetProcessingJob job, Long snapshotId, VerificationOutcome verification) {
        processingJobService.complete(job.id());
        metrics.recordDerivationOutcome("FINISHED");
        log.info("Derivation job {} (flinkJobId={}) completed; producedIcebergSnapshotId={}, {}",
                job.id(), job.flinkJobId(), snapshotId, verification.reason());

        stalePartitionLinkRepository.findByProcessingJobId(job.id()).ifPresent(link -> {
            StaleCandlePartitionService.ReconcileOutcome outcome = staleCandlePartitionService.reconcile(
                    link.instrumentToken(), link.tradingDate(), link.timeframe(), link.claimedGeneration(), job.id());
            log.info("Stale-partition reconciliation for job {} (instrumentToken={}, tradingDate={}): {}",
                    job.id(), link.instrumentToken(), link.tradingDate(), outcome);
        });
    }

    /**
     * Part 1 residual remediation (item 4), extended by Batch 3 / R1.09: confirms {@code
     * FINISHED} reflects this job's own complete, committed output using the job-specific
     * results file, not a global Iceberg snapshot-id diff. Blank lines are filtered out BEFORE
     * any count-based check (a results file with trailing blank lines must never be mistaken for
     * an incomplete/oversized output). When expected task identities were recorded at submission
     * time (R1.09, {@code dataset_processing_job_tasks}), reconciliation is by exact identity
     * (detecting missing, unexpected, and duplicate task identities) rather than by a coincidental
     * line-count match; jobs submitted before that mechanism existed fall back to the legacy
     * count-only check.
     */
    private VerificationOutcome verifyOutputCommitted(DatasetProcessingJob job) {
        String resultsFilePath = job.resultsFilePath();
        if (resultsFilePath == null) {
            // Pre-migration / legacy row submitted before this mechanism existed. There is no
            // trustworthy per-task evidence available; refuse to silently declare completion.
            return VerificationOutcome.failed("has no recorded results file; no trustworthy output "
                    + "reference is available to confirm this job's own commit");
        }

        java.nio.file.Path path = java.nio.file.Path.of(resultsFilePath);
        List<String> rawLines;
        try {
            if (!java.nio.file.Files.exists(path)) {
                return VerificationOutcome.failed("results file " + resultsFilePath + " does not exist "
                        + "(Flink reported FINISHED but never wrote job-specific output evidence)");
            }
            rawLines = java.nio.file.Files.readAllLines(path, java.nio.charset.StandardCharsets.UTF_8);
        } catch (IOException e) {
            return VerificationOutcome.failed("results file " + resultsFilePath + " could not be read: "
                    + e.getMessage());
        }

        // R1.09 fix: filter blanks BEFORE any count-based comparison, for both the identity and
        // legacy count-only reconciliation paths below.
        List<String> nonBlankLines = rawLines.stream().filter(line -> !line.isBlank()).toList();

        List<DerivationTaskResultLine> results = new ArrayList<>();
        for (String line : nonBlankLines) {
            try {
                results.add(objectMapper.readValue(line, DerivationTaskResultLine.class));
            } catch (IOException e) {
                return VerificationOutcome.failed("results file " + resultsFilePath
                        + " contains an unparseable line: " + e.getMessage());
            }
        }

        List<String> errors = new ArrayList<>();
        int totalProduced = 0;
        for (DerivationTaskResultLine result : results) {
            if (result.isFailure()) {
                errors.add(result.getCanonicalInstrumentId() + "/" + result.getTradingDate() + ": "
                        + result.getErrorMessage());
            }
            totalProduced += result.getProducedCandleCount();
        }
        if (!errors.isEmpty()) {
            return VerificationOutcome.failed(errors.size() + " of " + results.size()
                    + " task(s) reported an error: " + String.join("; ", errors));
        }

        List<DatasetProcessingJobTaskRepository.ExpectedTask> expectedTasks = taskRepository.findExpectedTasks(job.id());
        if (!expectedTasks.isEmpty()) {
            Optional<String> identityFailure = reconcileByIdentity(expectedTasks, results);
            if (identityFailure.isPresent()) {
                return VerificationOutcome.failed("results file " + resultsFilePath + " " + identityFailure.get());
            }
        } else {
            Integer expected = job.expectedTaskCount();
            if (expected != null && nonBlankLines.size() != expected) {
                return VerificationOutcome.failed("results file " + resultsFilePath + " has " + nonBlankLines.size()
                        + " line(s) but " + expected + " task(s) were submitted (incomplete output)");
            }
        }

        return VerificationOutcome.committed(results.size() + " task(s) verified via resultsFile="
                + resultsFilePath + " (totalProducedCandles=" + totalProduced + ")", results);
    }

    /**
     * Batch 3 / R1.09: reconciles the exact set of task identities actually reported in the
     * results file against the exact set recorded as expected at submission time, returning a
     * descriptive failure reason for the first problem class found (missing, duplicate, then
     * unexpected/unidentifiable), or empty if every expected identity appears in the results file
     * exactly once.
     */
    private static Optional<String> reconcileByIdentity(
            List<DatasetProcessingJobTaskRepository.ExpectedTask> expectedTasks, List<DerivationTaskResultLine> results) {
        Set<String> expectedIds = new HashSet<>();
        for (DatasetProcessingJobTaskRepository.ExpectedTask task : expectedTasks) {
            expectedIds.add(task.operationId());
        }

        Map<String, Integer> actualCounts = new HashMap<>();
        int unidentifiable = 0;
        for (DerivationTaskResultLine result : results) {
            String operationId = result.getOperationId();
            if (operationId == null) {
                unidentifiable++;
                continue;
            }
            actualCounts.merge(operationId, 1, Integer::sum);
        }
        if (unidentifiable > 0) {
            return Optional.of("contains " + unidentifiable + " line(s) with no operationId recorded, but "
                    + expectedTasks.size() + " expected task identities are on record for this job (cannot "
                    + "reconcile by identity)");
        }

        List<String> missing = expectedIds.stream().filter(id -> !actualCounts.containsKey(id)).sorted().toList();
        if (!missing.isEmpty()) {
            return Optional.of("is missing " + missing.size() + " expected task(s): " + String.join(", ", missing));
        }
        List<String> unexpected = actualCounts.keySet().stream().filter(id -> !expectedIds.contains(id)).sorted().toList();
        if (!unexpected.isEmpty()) {
            return Optional.of("contains " + unexpected.size() + " unexpected task(s) not recorded as submitted: "
                    + String.join(", ", unexpected));
        }
        List<String> duplicated = actualCounts.entrySet().stream()
                .filter(e -> e.getValue() > 1)
                .map(Map.Entry::getKey)
                .sorted()
                .toList();
        if (!duplicated.isEmpty()) {
            return Optional.of("contains " + duplicated.size() + " duplicated task result(s): "
                    + String.join(", ", duplicated));
        }
        return Optional.empty();
    }

    private record VerificationOutcome(boolean committed, String reason, List<DerivationTaskResultLine> resultLines) {
        static VerificationOutcome committed(String reason, List<DerivationTaskResultLine> resultLines) {
            return new VerificationOutcome(true, reason, resultLines);
        }

        static VerificationOutcome failed(String reason) {
            return new VerificationOutcome(false, reason, null);
        }
    }
}

