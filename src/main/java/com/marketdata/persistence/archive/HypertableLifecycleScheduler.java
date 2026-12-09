package com.marketdata.persistence.archive;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import com.marketdata.persistence.repository.ArchiveManifestRepository;
import com.marketdata.persistence.repository.HypertableMaintenanceRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

@Component
public class HypertableLifecycleScheduler {

    private static final Logger log = LoggerFactory.getLogger(HypertableLifecycleScheduler.class);
    private static final String TARGET_TABLE = "market_ticks";

    private final ColdStorageArchiver coldStorageArchiver;
    private final HypertableMaintenanceRepository maintenanceRepository;
    private final ArchiveManifestRepository manifestRepository;
    private final Optional<RemoteArchivePromoter> remoteArchivePromoter;
    private final boolean remoteRetentionDropEnabled;

    public HypertableLifecycleScheduler(
            ColdStorageArchiver coldStorageArchiver,
            HypertableMaintenanceRepository maintenanceRepository,
            ArchiveManifestRepository manifestRepository,
            Optional<RemoteArchivePromoter> remoteArchivePromoter,
            @Value("${marketdata.archive.enable-chunk-drop:false}") boolean remoteRetentionDropEnabled
    ) {
        this.coldStorageArchiver = coldStorageArchiver;
        this.maintenanceRepository = maintenanceRepository;
        this.manifestRepository = manifestRepository;
        this.remoteArchivePromoter = remoteArchivePromoter;
        this.remoteRetentionDropEnabled = remoteRetentionDropEnabled;
    }

    /**
     * Runs daily at 17:00:00 IST (Monday to Friday) after EOD reconciliation completes.
     */
    @Scheduled(cron = "0 0 17 * * MON-FRI", zone = "Asia/Kolkata")
    public void runEodStorageLifecycle() {
        LocalDate today = LocalDate.now(MarketTimeConstants.IST_ZONE_ID);
        log.info("Starting EOD Storage Lifecycle Maintenance for trading day: {}", today);

        try {
            // 1. Stage today's raw ticks to local archive with SHA-256 manifest
            ArchiveManifestEntity manifest = coldStorageArchiver.archiveTradingDayTicks(today);

            // 2. Compress TimescaleDB chunks older than thresholds (non-destructive storage optimization)
            maintenanceRepository.compressOlderChunks("market_ticks", "2 days");
            maintenanceRepository.compressOlderChunks("market_candles_1m", "14 days");

            // 2a. Batch 7: promote any locally-staged (or crash-interrupted) manifests to a
            // verified remote copy. This is the step that makes the retention gate below ever
            // able to succeed -- without it, no manifest can reach VERIFIED and chunk drop is
            // (correctly) permanently refused. A no-op when remote promotion isn't configured.
            promotePendingRemoteArchives();

            // 3. STRICT RETENTION SAFETY GATE:
            // Never drop database chunks when archive status is only LOCAL_STAGED or when remote drop is disabled.
            if (!remoteRetentionDropEnabled) {
                log.info("Skipping TimescaleDB chunk drop for '{}': remote retention deletion is disabled (latest archive status={}).",
                        TARGET_TABLE, manifest != null ? manifest.status() : "NONE");
                return;
            }

            LocalDate retentionCutoffDate = today.minusDays(30);
            Optional<ArchiveManifestEntity> verifiedCutoffManifest =
                    manifestRepository.findVerifiedManifest(retentionCutoffDate, TARGET_TABLE);

            if (verifiedCutoffManifest.isPresent() && isRemoteVerifiedArchive(verifiedCutoffManifest.get())) {
                log.info("Verified remote archive confirmed for cutoff date {} (URI={}). Dropping chunks older than 30 days.",
                        retentionCutoffDate, verifiedCutoffManifest.get().storageUri());
                maintenanceRepository.dropExpiredChunks(TARGET_TABLE, "30 days");
            } else {
                log.warn("RETENTION HALTED: Refusing to drop '{}' chunks older than 30 days because cutoff date {} does NOT have a VERIFIED remote archive.",
                        TARGET_TABLE, retentionCutoffDate);
            }

        } catch (Exception e) {
            log.error("EOD Storage Lifecycle Maintenance encountered an error", e);
        }
    }

    /**
     * Promotes every manifest still awaiting a verified remote copy (status
     * {@code LOCAL_STAGED} or {@code IN_PROGRESS}, oldest first). Each promotion is independent
     * and isolated: a failure for one trading day's manifest is logged and does not prevent
     * attempting the remaining ones, and never throws out of this method (so it never
     * interrupts the rest of the scheduled EOD lifecycle run).
     */
    private void promotePendingRemoteArchives() {
        if (remoteArchivePromoter.isEmpty()) {
            log.debug("Remote archive promotion is not configured (marketdata.archive.remote.enabled=false); " +
                    "'{}' archives remain LOCAL_STAGED only.", TARGET_TABLE);
            return;
        }

        List<ArchiveManifestEntity> pending = manifestRepository.findPendingRemotePromotion(TARGET_TABLE);
        if (pending.isEmpty()) {
            return;
        }

        log.info("Promoting {} pending '{}' archive manifest(s) to verified remote storage", pending.size(), TARGET_TABLE);
        for (ArchiveManifestEntity manifest : pending) {
            try {
                ArchiveManifestEntity result = remoteArchivePromoter.get().promote(manifest);
                if (result.status() != ArchiveStatus.VERIFIED) {
                    log.warn("Remote promotion did not reach VERIFIED for {} ({}): status={}, error={}",
                            manifest.tradingDate(), manifest.manifestId(), result.status(), result.errorMessage());
                }
            } catch (Exception e) {
                log.error("Unexpected failure promoting manifest {} for trading date {}",
                        manifest.manifestId(), manifest.tradingDate(), e);
            }
        }
    }

    private boolean isRemoteVerifiedArchive(ArchiveManifestEntity entity) {
        return entity.status() == ArchiveStatus.VERIFIED
                && entity.storageUri() != null
                && !entity.storageUri().startsWith("file://");
    }
}
