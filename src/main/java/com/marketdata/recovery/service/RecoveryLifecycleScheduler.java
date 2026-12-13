package com.marketdata.recovery.service;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.recovery.checkpoint.CheckpointManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.LocalDate;

@Component
@ConditionalOnProperty(prefix = "marketdata.live", name = "role", havingValue = "GATEWAY", matchIfMissing = true)
public class RecoveryLifecycleScheduler {

    private static final Logger log = LoggerFactory.getLogger(RecoveryLifecycleScheduler.class);

    private final MarketDataRecoveryService recoveryService;
    private final CheckpointManager checkpointManager;

    public RecoveryLifecycleScheduler(
            MarketDataRecoveryService recoveryService,
            CheckpointManager checkpointManager
    ) {
        this.recoveryService = recoveryService;
        this.checkpointManager = checkpointManager;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        recoveryService.runStartupCheckpointGapRecovery();
    }

    /**
     * Flushes dirty in-memory stream checkpoints to PostgreSQL every 10 seconds.
     */
    @Scheduled(fixedDelay = 10000)
    public void flushCheckpointsPeriodically() {
        checkpointManager.flushDirtyCheckpoints();
    }

    /**
     * Checks and drains fallback disk spool files every 60 seconds when Kafka is healthy.
     */
    @Scheduled(fixedDelay = 60000)
    public void drainFallbackSpoolPeriodically() {
        recoveryService.triggerSpoolReplay(true);
    }

    /**
     * Runs daily EOD Authoritative Reconciliation at 16:15:00 IST (Monday to Friday).
     */
    @Scheduled(cron = "0 15 16 * * MON-FRI", zone = "Asia/Kolkata")
    public void runScheduledEodReconciliation() {
        LocalDate today = LocalDate.now(MarketTimeConstants.IST_ZONE_ID);
        log.info("CRON TRIGGER: Starting 16:15 IST EOD Reconciliation for {}", today);
        recoveryService.reconcileAllActiveSubscriptions(today);
    }
}