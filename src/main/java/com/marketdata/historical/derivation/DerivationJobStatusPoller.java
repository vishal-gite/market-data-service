package com.marketdata.historical.derivation;

import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobService;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Polls the Flink REST API for every in-flight {@code TIMEFRAME_DERIVATION} job (tracked via
 * {@code dataset_processing_jobs.flink_job_id}), and on reaching a terminal state reconciles the
 * outcome: {@code FINISHED} invokes {@link IcebergSnapshotInspectorClient} to record the
 * committed snapshot id then marks the job {@code COMPLETED} -- but only after confirming
 * (Task 1.9) the resolved snapshot id actually differs from {@code
 * dataset_processing_jobs.pre_submission_iceberg_snapshot_id} (the baseline captured by {@link
 * DerivationOrchestrationService} just before submission); an unchanged snapshot id means
 * FINISHED did not actually correspond to a real Iceberg commit, so the job is marked {@code
 * FAILED} instead, same as a genuine Flink-side failure. {@code FAILED}/{@code CANCELED} marks
 * it {@code FAILED}; {@code NOT_FOUND} is left alone (not retried automatically — the
 * JobManager having "forgotten" a job id it issued is an anomaly requiring operator judgment,
 * not an automatic failure, since the job may in fact have committed successfully before being
 * evicted from Flink's in-memory history).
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
    private final StalePartitionReprocessingLinkRepository stalePartitionLinkRepository;
    private final StaleCandlePartitionService staleCandlePartitionService;
    private final HistoricalProcessingMetrics metrics;

    public DerivationJobStatusPoller(
            DatasetProcessingJobService processingJobService,
            FlinkRestClient flinkRestClient,
            IcebergSnapshotInspectorClient snapshotInspectorClient,
            StalePartitionReprocessingLinkRepository stalePartitionLinkRepository,
            StaleCandlePartitionService staleCandlePartitionService,
            HistoricalProcessingMetrics metrics
    ) {
        this.processingJobService = processingJobService;
        this.flinkRestClient = flinkRestClient;
        this.snapshotInspectorClient = snapshotInspectorClient;
        this.stalePartitionLinkRepository = stalePartitionLinkRepository;
        this.staleCandlePartitionService = staleCandlePartitionService;
        this.metrics = metrics;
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
        Optional<Long> snapshotId = snapshotInspectorClient.currentSnapshotId();

        // Task 1.9: don't trust Flink's FINISHED status in isolation. If a baseline snapshot was
        // actually captured at submission time (job.preSubmissionIcebergSnapshotId() != null) and
        // the table's snapshot id is unchanged, no new Iceberg commit is evidenced -- FINISHED is
        // then a false positive (e.g. the job's own IcebergRowDeltaWriter.replace() silently
        // failed to commit) and must not be declared COMPLETED.
        Long preSubmissionSnapshotId = job.preSubmissionIcebergSnapshotId();
        if (preSubmissionSnapshotId != null && snapshotId.isPresent() && snapshotId.get().equals(preSubmissionSnapshotId)) {
            log.error("Derivation job {} (flinkJobId={}) reported FINISHED but the Iceberg snapshot id is "
                            + "unchanged from before submission (snapshotId={}); no new commit is evidenced -- "
                            + "treating as a failure rather than silently completing.",
                    job.id(), job.flinkJobId(), snapshotId.get());
            onTerminalFailure(job, "Flink job " + job.flinkJobId() + " reported FINISHED but produced no new "
                    + "Iceberg snapshot (expected a commit beyond snapshotId=" + snapshotId.get() + ")");
            return;
        }

        if (snapshotId.isPresent()) {
            processingJobService.recordProducedSnapshot(job.id(), snapshotId.get());
        } else {
            log.warn("Derivation job {} (flinkJobId={}) FINISHED but no Iceberg snapshot could be resolved; "
                    + "completing without a recorded snapshot id.", job.id(), job.flinkJobId());
        }
        processingJobService.complete(job.id());
        metrics.recordDerivationOutcome("FINISHED");
        log.info("Derivation job {} (flinkJobId={}) completed; producedIcebergSnapshotId={}",
                job.id(), job.flinkJobId(), snapshotId.orElse(null));

        stalePartitionLinkRepository.findByProcessingJobId(job.id()).ifPresent(link -> {
            StaleCandlePartitionService.ReconcileOutcome outcome = staleCandlePartitionService.reconcile(
                    link.instrumentToken(), link.tradingDate(), link.timeframe(), link.claimedGeneration(), job.id());
            log.info("Stale-partition reconciliation for job {} (instrumentToken={}, tradingDate={}): {}",
                    job.id(), link.instrumentToken(), link.tradingDate(), outcome);
        });
    }
}
