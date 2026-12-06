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
 */
@Component
public class DerivationJobRecoveryScheduler {

    private static final Logger log = LoggerFactory.getLogger(DerivationJobRecoveryScheduler.class);

    private final DatasetProcessingJobService processingJobService;
    private final DerivationJobStatusPoller statusPoller;
    private final long stuckAfterSeconds;

    public DerivationJobRecoveryScheduler(
            DatasetProcessingJobService processingJobService,
            DerivationJobStatusPoller statusPoller,
            @Value("${marketdata.historical.derivation.recovery.stuck-after-seconds:600}") long stuckAfterSeconds
    ) {
        this.processingJobService = processingJobService;
        this.statusPoller = statusPoller;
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
                statusPoller.onTerminalFailure(job, "Reclaimed after being stuck RUNNING with no flink_job_id for "
                        + "longer than " + stuckAfterSeconds + "s (likely an application crash during Flink submission)");
            } catch (RuntimeException e) {
                log.error("Unexpected error reclaiming stuck derivation job {}: {}", job.id(), e.getMessage(), e);
            }
        }
    }
}
