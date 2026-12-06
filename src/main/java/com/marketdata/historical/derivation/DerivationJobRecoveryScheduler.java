package com.marketdata.historical.derivation;

import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.DatasetProcessingJobService;
import com.marketdata.historical.dataset.ProcessingJobType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;

/**
 * Reclaims {@code TIMEFRAME_DERIVATION} {@link DatasetProcessingJob} rows stuck {@code RUNNING}
 * forever because the application crashed between {@link DatasetProcessingJobService#startOrResume}
 * and the subsequent {@code recordFlinkJobId} call — i.e. before the job was ever actually
 * submitted to Flink (Task 1.10). These rows are invisible to {@link DerivationJobStatusPoller},
 * which only polls jobs that have a {@code flink_job_id} to poll Flink's REST API with; without
 * this sweep, such a row would never transition out of {@code RUNNING}, permanently blocking its
 * {@code idempotency_key} from ever being retried via {@code startOrResume}'s FAILED→RUNNING
 * reset path.
 *
 * <p>Reuses {@link DerivationJobStatusPoller#onTerminalFailure} so a reclaimed job gets the same
 * {@code FAILED} transition and stale-partition claim release as a genuine Flink-side failure
 * (mirroring {@code ExportJobRecoveryScheduler}'s sweep pattern for export jobs).</p>
 *
 * <p><b>Part 1 residual remediation (item 6)</b>: a stuck row with no {@code flink_job_id} is no
 * longer treated uniformly. If {@code submission_attempted_at} is null, the application crashed
 * before ever contacting Flink under any name; Flink has no knowledge of this job, so it is safe
 * to fail immediately (as before), freeing the idempotency key for retry. If {@code
 * submission_attempted_at} is non-null, a real HTTP submission attempt was made and its outcome
 * is uncertain — Flink may have accepted and be genuinely running the job. Before failing (and
 * thereby permitting a resubmission that could become a second, concurrent execution of the same
 * logical work), this sweep reconciles by the job's deterministic Flink name ({@link
 * DerivationOrchestrationService#deterministicFlinkJobName}) via {@link
 * FlinkRestClient#findJobIdByName}: if found, the row adopts that {@code flink_job_id} instead of
 * being failed, and ordinary polling ({@link DerivationJobStatusPoller}) takes over from there.</p>
 */
@Component
public class DerivationJobRecoveryScheduler {

    private static final Logger log = LoggerFactory.getLogger(DerivationJobRecoveryScheduler.class);

    private final DatasetProcessingJobService processingJobService;
    private final DerivationJobStatusPoller statusPoller;
    private final FlinkRestClient flinkRestClient;
    private final long stuckAfterSeconds;

    public DerivationJobRecoveryScheduler(
            DatasetProcessingJobService processingJobService,
            DerivationJobStatusPoller statusPoller,
            FlinkRestClient flinkRestClient,
            @Value("${marketdata.historical.derivation.recovery.stuck-after-seconds:600}") long stuckAfterSeconds
    ) {
        this.processingJobService = processingJobService;
        this.statusPoller = statusPoller;
        this.flinkRestClient = flinkRestClient;
        this.stuckAfterSeconds = stuckAfterSeconds;
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.derivation.recovery.sweep-interval-ms:300000}")
    public void reclaimStuckRunningJobs() {
        Instant olderThan = Instant.now().minus(stuckAfterSeconds, ChronoUnit.SECONDS);
        List<DatasetProcessingJob> stuck = processingJobService.findStuckRunningWithoutFlinkJobId(
                ProcessingJobType.TIMEFRAME_DERIVATION, olderThan);
        if (stuck.isEmpty()) {
            return;
        }
        log.info("Derivation job recovery sweep found {} job(s) stuck RUNNING with no flink_job_id", stuck.size());
        for (DatasetProcessingJob job : stuck) {
            try {
                if (reconcileUncertainSubmission(job)) {
                    continue;
                }
                statusPoller.onTerminalFailure(job, "Reclaimed after being stuck RUNNING with no flink_job_id for "
                        + "longer than " + stuckAfterSeconds + "s (likely an application crash during Flink submission)");
            } catch (RuntimeException e) {
                log.error("Unexpected error reclaiming stuck derivation job {}: {}", job.id(), e.getMessage(), e);
            }
        }
    }

    /**
     * @return {@code true} if a genuine (uncertain) submission attempt was reconciled to an
     *         actual Flink job, meaning the caller must NOT fail/retry this row; {@code false}
     *         if no submission was ever attempted, or Flink has no record of it, meaning normal
     *         fail+retry handling should proceed.
     */
    private boolean reconcileUncertainSubmission(DatasetProcessingJob job) {
        if (job.submissionAttemptedAt() == null) {
            return false;
        }
        String jobName = DerivationOrchestrationService.deterministicFlinkJobName(job.id());
        Optional<String> found = flinkRestClient.findJobIdByName(jobName);
        if (found.isEmpty()) {
            log.warn("Derivation job {} had a submission attempt ({}) but Flink has no job named {}; "
                            + "treating as genuinely failed.", job.id(), job.submissionAttemptedAt(), jobName);
            return false;
        }
        processingJobService.recordFlinkJobId(job.id(), found.get());
        log.info("Derivation job {} reconciled to existing Flink job {} (found by name {}); adopted instead of "
                + "being failed/resubmitted.", job.id(), found.get(), jobName);
        return true;
    }
}
