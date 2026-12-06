package com.marketdata.historical.export;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

/**
 * Reclaims {@link ExportJob} rows stuck {@code RUNNING} after an application restart or a
 * crashed subprocess (no completion/failure was ever recorded) by re-attempting execution,
 * mirroring {@code ResearchDatasetRevisionPublicationRecoveryScheduler}'s sweep pattern. {@link
 * ExportJobService#tryStartRunning} is itself idempotent (guarded by the {@code RUNNING}/{@code
 * PENDING}/{@code FAILED} status check), so a job already completed by the time the sweep runs
 * is simply skipped.
 */
@Component
public class ExportJobRecoveryScheduler {

    private static final Logger log = LoggerFactory.getLogger(ExportJobRecoveryScheduler.class);

    private final ExportJobService exportJobService;
    private final ExportJobRepository exportJobRepository;
    private final ExportJobExecutionService executionService;
    private final long stuckAfterSeconds;

    public ExportJobRecoveryScheduler(
            ExportJobService exportJobService,
            ExportJobRepository exportJobRepository,
            ExportJobExecutionService executionService,
            @Value("${marketdata.historical.export.recovery.stuck-after-seconds:600}") long stuckAfterSeconds
    ) {
        this.exportJobService = exportJobService;
        this.exportJobRepository = exportJobRepository;
        this.executionService = executionService;
        this.stuckAfterSeconds = stuckAfterSeconds;
    }

    @Scheduled(fixedDelayString = "${marketdata.historical.export.recovery.sweep-interval-ms:300000}")
    public void reclaimStuckRunningJobs() {
        Instant olderThan = Instant.now().minus(stuckAfterSeconds, ChronoUnit.SECONDS);
        List<ExportJob> stuck = exportJobRepository.findStuckRunning(olderThan);
        if (stuck.isEmpty()) {
            return;
        }
        log.info("Export job recovery sweep found {} stuck RUNNING job(s)", stuck.size());
        for (ExportJob job : stuck) {
            try {
                // Force the stuck row back to FAILED first so tryStartRunning's PENDING/FAILED
                // guard can re-claim it (a RUNNING row can't transition to RUNNING again).
                exportJobService.fail(job.id(), "Reclaimed after being stuck RUNNING for longer than "
                        + stuckAfterSeconds + "s (likely an application restart mid-export)");
                executionService.executeAsync(job.id());
            } catch (RuntimeException e) {
                log.error("Unexpected error reclaiming stuck export job {}: {}", job.id(), e.getMessage(), e);
            }
        }
    }
}
