package com.marketdata.historical.derivation;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.historical.dataset.DatasetProcessingJob;
import com.marketdata.historical.dataset.ProcessingJobStatus;
import com.marketdata.historical.dataset.ProcessingJobType;
import com.marketdata.historical.dataset.StaleCandlePartition;
import com.marketdata.historical.dataset.StaleCandlePartitionService;
import com.marketdata.historical.dataset.StalePartitionStatus;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.instrument.canonical.ProviderName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class StalePartitionReprocessingSchedulerTest {

    private final StaleCandlePartitionService staleCandlePartitionService = mock(StaleCandlePartitionService.class);
    private final CanonicalInstrumentIdResolver canonicalInstrumentIdResolver = mock(CanonicalInstrumentIdResolver.class);
    private final LiveMarketDataProvider liveMarketDataProvider = mock(LiveMarketDataProvider.class);
    private final DerivationOrchestrationService orchestrationService = mock(DerivationOrchestrationService.class);
    private final StalePartitionReprocessingLinkRepository linkRepository = mock(StalePartitionReprocessingLinkRepository.class);

    private final StalePartitionReprocessingScheduler scheduler = new StalePartitionReprocessingScheduler(
            staleCandlePartitionService, canonicalInstrumentIdResolver, liveMarketDataProvider,
            orchestrationService, linkRepository, "NSE_EQUITY");

    @Test
    void doesNothingWhenNoPartitionsArePending() {
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of());

        scheduler.reprocessPendingPartitions();

        verifyNoInteractions(canonicalInstrumentIdResolver, orchestrationService, linkRepository);
    }

    @Test
    void skipsAndLeavesPendingWhenCanonicalIdCannotBeResolved() {
        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L)).thenReturn(Optional.empty());

        scheduler.reprocessPendingPartitions();

        verify(staleCandlePartitionService, never()).beginReprocessing(anyLong(), any(), anyString());
        verifyNoInteractions(orchestrationService, linkRepository);
    }

    @Test
    void skipsWhenAnotherSweepAlreadyClaimedThePartition() {
        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L)).thenReturn(Optional.of("NSE:RELIANCE"));
        when(staleCandlePartitionService.beginReprocessing(12345L, partition.tradingDate(), "1m"))
                .thenReturn(Optional.empty());

        scheduler.reprocessPendingPartitions();

        verifyNoInteractions(orchestrationService, linkRepository);
    }

    @Test
    void submitsABatchAndPersistsTheLinkOnSuccessfulClaim() {
        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L)).thenReturn(Optional.of("NSE:RELIANCE"));
        when(staleCandlePartitionService.beginReprocessing(12345L, partition.tradingDate(), "1m"))
                .thenReturn(Optional.of(3L));
        UUID jobId = UUID.randomUUID();
        DatasetProcessingJob job = new DatasetProcessingJob(jobId, ProcessingJobType.TIMEFRAME_DERIVATION, null,
                ProcessingJobStatus.RUNNING, "key", Instant.now(), null, null, "flink-job-x", null);
        when(orchestrationService.submitDerivationBatch(eq(List.of("NSE:RELIANCE")), eq("KITE"),
                eq(partition.tradingDate()), eq(partition.tradingDate()), eq(MarketSegment.NSE_EQUITY),
                any())).thenReturn(job);

        scheduler.reprocessPendingPartitions();

        verify(linkRepository).insert(jobId, 12345L, partition.tradingDate(), "1m", 3L);
        verify(staleCandlePartitionService, never()).abandonReprocessing(anyLong(), any(), anyString());
    }

    @Test
    void releasesTheClaimWhenSubmissionFails() {
        StaleCandlePartition partition = partition(12345L, LocalDate.of(2024, 6, 10));
        when(staleCandlePartitionService.findPendingReprocess()).thenReturn(List.of(partition));
        when(liveMarketDataProvider.current()).thenReturn(ProviderName.KITE);
        when(canonicalInstrumentIdResolver.resolve(ProviderName.KITE, 12345L)).thenReturn(Optional.of("NSE:RELIANCE"));
        when(staleCandlePartitionService.beginReprocessing(12345L, partition.tradingDate(), "1m"))
                .thenReturn(Optional.of(3L));
        when(orchestrationService.submitDerivationBatch(any(), anyString(), any(), any(), any(), any()))
                .thenThrow(new DerivationOrchestrationService.DerivationSubmissionException("boom", new RuntimeException()));

        scheduler.reprocessPendingPartitions();

        verify(linkRepository, never()).insert(any(), anyLong(), any(), anyString(), anyLong());
        verify(staleCandlePartitionService, times(1)).abandonReprocessing(12345L, partition.tradingDate(), "1m");
    }

    private static StaleCandlePartition partition(long instrumentToken, LocalDate tradingDate) {
        return new StaleCandlePartition(instrumentToken, tradingDate, "1m", Instant.now(), Instant.now(), 1,
                StalePartitionStatus.PENDING_REPROCESS, 1L, null, "correction-1", null, null);
    }
}
