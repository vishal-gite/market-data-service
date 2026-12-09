package com.marketdata.persistence.archive;

import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import com.marketdata.persistence.repository.ArchiveManifestRepository;
import com.marketdata.persistence.repository.HypertableMaintenanceRepository;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Batch 7: verifies {@code HypertableLifecycleScheduler}'s new remote-promotion step (2a)
 * is invoked for every pending manifest when a {@link RemoteArchivePromoter} is configured,
 * is skipped cleanly (no-op, no exception) when it isn't, and that a single manifest's
 * promotion failure never aborts the rest of the scheduled EOD run.
 */
class HypertableLifecycleSchedulerTest {

    private static final String TARGET_TABLE = "market_ticks";

    @Test
    void promotesAllPendingManifestsWhenPromoterIsConfigured() {
        ColdStorageArchiver archiver = mock(ColdStorageArchiver.class);
        HypertableMaintenanceRepository maintenanceRepository = mock(HypertableMaintenanceRepository.class);
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        RemoteArchivePromoter promoter = mock(RemoteArchivePromoter.class);

        ArchiveManifestEntity today = manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now());
        when(archiver.archiveTradingDayTicks(any())).thenReturn(today);

        ArchiveManifestEntity pendingA = manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now().minusDays(1));
        ArchiveManifestEntity pendingB = manifestOf(ArchiveStatus.IN_PROGRESS, LocalDate.now().minusDays(2));
        when(manifestRepository.findPendingRemotePromotion(TARGET_TABLE)).thenReturn(List.of(pendingA, pendingB));
        when(promoter.promote(pendingA)).thenReturn(withStatus(pendingA, ArchiveStatus.VERIFIED));
        when(promoter.promote(pendingB)).thenReturn(withStatus(pendingB, ArchiveStatus.FAILED));

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.of(promoter), false);

        scheduler.runEodStorageLifecycle();

        verify(promoter).promote(pendingA);
        verify(promoter).promote(pendingB);
        // retention drop must stay disabled regardless of promotion outcomes (gate is independent)
        verify(maintenanceRepository, never()).dropExpiredChunks(anyString(), anyString());
    }

    @Test
    void doesNotAttemptPromotionWhenNoPromoterIsConfigured() {
        ColdStorageArchiver archiver = mock(ColdStorageArchiver.class);
        HypertableMaintenanceRepository maintenanceRepository = mock(HypertableMaintenanceRepository.class);
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);

        when(archiver.archiveTradingDayTicks(any()))
                .thenReturn(manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now()));

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.empty(), false);

        scheduler.runEodStorageLifecycle();

        verify(manifestRepository, never()).findPendingRemotePromotion(anyString());
    }

    @Test
    void onePendingManifestFailureDoesNotPreventPromotingTheRest() {
        ColdStorageArchiver archiver = mock(ColdStorageArchiver.class);
        HypertableMaintenanceRepository maintenanceRepository = mock(HypertableMaintenanceRepository.class);
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        RemoteArchivePromoter promoter = mock(RemoteArchivePromoter.class);

        when(archiver.archiveTradingDayTicks(any()))
                .thenReturn(manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now()));

        ArchiveManifestEntity pendingA = manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now().minusDays(1));
        ArchiveManifestEntity pendingB = manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now().minusDays(2));
        when(manifestRepository.findPendingRemotePromotion(TARGET_TABLE)).thenReturn(List.of(pendingA, pendingB));
        when(promoter.promote(pendingA)).thenThrow(new RuntimeException("transient network error"));
        when(promoter.promote(pendingB)).thenReturn(withStatus(pendingB, ArchiveStatus.VERIFIED));

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.of(promoter), false);

        scheduler.runEodStorageLifecycle();

        verify(promoter).promote(pendingA);
        verify(promoter).promote(pendingB);
    }

    private static ArchiveManifestEntity manifestOf(ArchiveStatus status, LocalDate tradingDate) {
        return new ArchiveManifestEntity(
                UUID.randomUUID(), tradingDate, TARGET_TABLE,
                "file:///tmp/market_ticks_" + tradingDate + ".jsonl.gz",
                10L, 100L, "deadbeef", status, null, Instant.now(), Instant.now());
    }

    private static ArchiveManifestEntity withStatus(ArchiveManifestEntity manifest, ArchiveStatus status) {
        return new ArchiveManifestEntity(
                manifest.manifestId(), manifest.tradingDate(), manifest.targetTable(), manifest.storageUri(),
                manifest.recordCount(), manifest.compressedSizeBytes(), manifest.checksumSha256(), status,
                null, manifest.startedAt(), Instant.now());
    }
}
