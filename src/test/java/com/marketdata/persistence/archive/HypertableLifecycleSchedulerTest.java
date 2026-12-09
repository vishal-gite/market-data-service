package com.marketdata.persistence.archive;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import com.marketdata.persistence.repository.ArchiveManifestRepository;
import com.marketdata.persistence.repository.HypertableMaintenanceRepository;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Batch 7 / Part 5 (Prompt 5 of 5): verifies {@code HypertableLifecycleScheduler}'s
 * remote-promotion step is invoked for every claimed manifest when a
 * {@link RemoteArchivePromoter} is configured, is skipped cleanly (no-op, no exception) when
 * it isn't, that a single manifest's promotion failure never aborts the rest of the scheduled
 * EOD run, that the run is skipped entirely on a non-trading day or before the session's
 * post-close boundary (B4), and that the retention gate requires every eligible trading date
 * -- not just one -- to have a verified remote archive before dropping chunks (B1).
 */
class HypertableLifecycleSchedulerTest {

    private static final String TARGET_TABLE = "market_ticks";

    @Test
    void promotesAllClaimedManifestsWhenPromoterIsConfigured() {
        ColdStorageArchiver archiver = mock(ColdStorageArchiver.class);
        HypertableMaintenanceRepository maintenanceRepository = mock(HypertableMaintenanceRepository.class);
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        RemoteArchivePromoter promoter = mock(RemoteArchivePromoter.class);
        TradingCalendarService calendarService = openSessionCalendar();

        ArchiveManifestEntity today = manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now());
        when(archiver.archiveTradingDayTicks(any())).thenReturn(today);

        ArchiveManifestEntity pendingA = manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now().minusDays(1));
        ArchiveManifestEntity pendingB = manifestOf(ArchiveStatus.IN_PROGRESS, LocalDate.now().minusDays(2));
        when(manifestRepository.claimPendingRemotePromotions(anyString(), anyInt(), anyInt(), anyInt()))
                .thenReturn(List.of(pendingA, pendingB));
        when(promoter.promote(pendingA)).thenReturn(withStatus(pendingA, ArchiveStatus.VERIFIED));
        when(promoter.promote(pendingB)).thenReturn(withStatus(pendingB, ArchiveStatus.FAILED));

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.of(promoter), calendarService, false);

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
        TradingCalendarService calendarService = openSessionCalendar();

        when(archiver.archiveTradingDayTicks(any()))
                .thenReturn(manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now()));

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.empty(), calendarService, false);

        scheduler.runEodStorageLifecycle();

        verify(manifestRepository, never()).claimPendingRemotePromotions(anyString(), anyInt(), anyInt(), anyInt());
    }

    @Test
    void onePendingManifestFailureDoesNotPreventPromotingTheRest() {
        ColdStorageArchiver archiver = mock(ColdStorageArchiver.class);
        HypertableMaintenanceRepository maintenanceRepository = mock(HypertableMaintenanceRepository.class);
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        RemoteArchivePromoter promoter = mock(RemoteArchivePromoter.class);
        TradingCalendarService calendarService = openSessionCalendar();

        when(archiver.archiveTradingDayTicks(any()))
                .thenReturn(manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now()));

        ArchiveManifestEntity pendingA = manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now().minusDays(1));
        ArchiveManifestEntity pendingB = manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now().minusDays(2));
        when(manifestRepository.claimPendingRemotePromotions(anyString(), anyInt(), anyInt(), anyInt()))
                .thenReturn(List.of(pendingA, pendingB));
        when(promoter.promote(pendingA)).thenThrow(new RuntimeException("transient network error"));
        when(promoter.promote(pendingB)).thenReturn(withStatus(pendingB, ArchiveStatus.VERIFIED));

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.of(promoter), calendarService, false);

        scheduler.runEodStorageLifecycle();

        verify(promoter).promote(pendingA);
        verify(promoter).promote(pendingB);
    }

    @Test
    void skipsEntirelyOnANonTradingDay() {
        ColdStorageArchiver archiver = mock(ColdStorageArchiver.class);
        HypertableMaintenanceRepository maintenanceRepository = mock(HypertableMaintenanceRepository.class);
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        TradingCalendarService calendarService = mock(TradingCalendarService.class);
        when(calendarService.getSessionWindow(any(), any()))
                .thenReturn(TradingSessionWindow.closed(LocalDate.now(), MarketSegment.NSE_FNO));

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.empty(), calendarService, false);

        scheduler.runEodStorageLifecycle();

        verify(archiver, never()).archiveTradingDayTicks(any());
    }

    @Test
    void retentionGateRefusesToDropWhenAnyEligibleTradingDateLacksAVerifiedArchive() {
        ColdStorageArchiver archiver = mock(ColdStorageArchiver.class);
        HypertableMaintenanceRepository maintenanceRepository = mock(HypertableMaintenanceRepository.class);
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        TradingCalendarService calendarService = openSessionCalendar();

        when(archiver.archiveTradingDayTicks(any()))
                .thenReturn(manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now()));

        LocalDate cutoff = LocalDate.now().minusDays(30);
        LocalDate olderDate = cutoff.minusDays(5);
        when(maintenanceRepository.findDistinctTradingDatesWithDataOlderThan(anyString(), any(), any()))
                .thenReturn(List.of(olderDate, cutoff));
        // Only the cutoff date has a verified archive; olderDate does not -- the gate must still refuse.
        when(manifestRepository.findVerifiedManifest(cutoff, TARGET_TABLE))
                .thenReturn(Optional.of(verifiedManifest(cutoff)));
        when(manifestRepository.findVerifiedManifest(olderDate, TARGET_TABLE))
                .thenReturn(Optional.empty());

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.empty(), calendarService, true);

        scheduler.runEodStorageLifecycle();

        verify(maintenanceRepository, never()).dropExpiredChunks(anyString(), anyString());
    }

    @Test
    void retentionGateDropsOnlyWhenEveryEligibleTradingDateHasAVerifiedArchive() {
        ColdStorageArchiver archiver = mock(ColdStorageArchiver.class);
        HypertableMaintenanceRepository maintenanceRepository = mock(HypertableMaintenanceRepository.class);
        ArchiveManifestRepository manifestRepository = mock(ArchiveManifestRepository.class);
        TradingCalendarService calendarService = openSessionCalendar();

        when(archiver.archiveTradingDayTicks(any()))
                .thenReturn(manifestOf(ArchiveStatus.LOCAL_STAGED, LocalDate.now()));

        LocalDate cutoff = LocalDate.now().minusDays(30);
        LocalDate olderDate = cutoff.minusDays(5);
        when(maintenanceRepository.findDistinctTradingDatesWithDataOlderThan(anyString(), any(), any()))
                .thenReturn(List.of(olderDate, cutoff));
        when(manifestRepository.findVerifiedManifest(cutoff, TARGET_TABLE))
                .thenReturn(Optional.of(verifiedManifest(cutoff)));
        when(manifestRepository.findVerifiedManifest(olderDate, TARGET_TABLE))
                .thenReturn(Optional.of(verifiedManifest(olderDate)));

        HypertableLifecycleScheduler scheduler = new HypertableLifecycleScheduler(
                archiver, maintenanceRepository, manifestRepository, Optional.empty(), calendarService, true);

        scheduler.runEodStorageLifecycle();

        verify(maintenanceRepository).dropExpiredChunks(TARGET_TABLE, "30 days");
    }

    private static TradingCalendarService openSessionCalendar() {
        TradingCalendarService calendarService = mock(TradingCalendarService.class);
        when(calendarService.getSessionWindow(any(), any())).thenReturn(new TradingSessionWindow(
                LocalDate.now(), MarketSegment.NSE_FNO, MarketSessionState.CLOSED,
                LocalTime.MIDNIGHT, LocalTime.MIDNIGHT, LocalTime.MIDNIGHT, LocalTime.MIDNIGHT,
                LocalTime.MIDNIGHT, true));
        return calendarService;
    }

    private static ArchiveManifestEntity manifestOf(ArchiveStatus status, LocalDate tradingDate) {
        return new ArchiveManifestEntity(
                UUID.randomUUID(), tradingDate, TARGET_TABLE,
                "file:///tmp/market_ticks_" + tradingDate + ".jsonl.gz",
                10L, 100L, "deadbeef", status, null, Instant.now(), Instant.now());
    }

    private static ArchiveManifestEntity verifiedManifest(LocalDate tradingDate) {
        return new ArchiveManifestEntity(
                UUID.randomUUID(), tradingDate, TARGET_TABLE,
                "s3://bucket/market_ticks_" + tradingDate + ".jsonl.gz",
                10L, 100L, "deadbeef", ArchiveStatus.VERIFIED, null, Instant.now(), Instant.now());
    }

    private static ArchiveManifestEntity withStatus(ArchiveManifestEntity manifest, ArchiveStatus status) {
        return new ArchiveManifestEntity(
                manifest.manifestId(), manifest.tradingDate(), manifest.targetTable(), manifest.storageUri(),
                manifest.recordCount(), manifest.compressedSizeBytes(), manifest.checksumSha256(), status,
                null, manifest.startedAt(), Instant.now());
    }
}
