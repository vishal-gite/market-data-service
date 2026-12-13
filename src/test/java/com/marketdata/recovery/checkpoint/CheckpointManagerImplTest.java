package com.marketdata.recovery.checkpoint;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.service.TradingCalendarService;
import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.recovery.gap.GapDetectionService;
import com.marketdata.recovery.gap.GapRepository;
import com.marketdata.recovery.reconciliation.EodReconciliationService;
import com.marketdata.recovery.replay.ReplayEngine;
import com.marketdata.recovery.service.MarketDataRecoveryServiceImpl;
import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.repository.SubscriptionRepository;
import com.marketdata.normalization.model.TimestampSource;
import org.mockito.ArgumentCaptor;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckpointManagerImplTest {

    @Test
    void partialTickPreservesLastKnownVolumeAndOpenInterest() {
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:00:00Z"), ZoneOffset.UTC);
        CheckpointManagerImpl manager = new CheckpointManagerImpl(mock(CheckpointRepository.class), clock, "test");
        Instant firstTime = Instant.parse("2026-11-11T06:59:58Z");

        manager.recordTickProgress(tick(501, 120L, 15L, firstTime));
        manager.recordTickProgress(tick(501, null, null, firstTime.plusSeconds(1)));

        StreamCheckpoint checkpoint = manager.getCheckpoint(501).orElseThrow();
        assertEquals(120L, checkpoint.lastCumulativeVolume());
        assertEquals(15L, checkpoint.lastOpenInterest());
        assertEquals(firstTime.plusSeconds(1), checkpoint.lastTickTime());
    }

    @Test
    void outOfOrderTickDoesNotRegressCheckpointOrCumulativeValues() {
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:00:00Z"), ZoneOffset.UTC);
        CheckpointManagerImpl manager = new CheckpointManagerImpl(mock(CheckpointRepository.class), clock, "test");
        Instant latestTime = Instant.parse("2026-11-11T06:59:58Z");

        manager.recordTickProgress(tick(501, 125L, 16L, latestTime));
        manager.recordTickProgress(tick(501, 120L, 15L, latestTime.minusSeconds(1)));

        StreamCheckpoint checkpoint = manager.getCheckpoint(501).orElseThrow();
        assertEquals(latestTime, checkpoint.lastTickTime());
        assertEquals(125L, checkpoint.lastCumulativeVolume());
        assertEquals(16L, checkpoint.lastOpenInterest());
    }

    @Test
    void outOfOrderCandleFinalizationDoesNotRegressCheckpointBucket() {
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:00:00Z"), ZoneOffset.UTC);
        CheckpointManagerImpl manager = new CheckpointManagerImpl(mock(CheckpointRepository.class), clock, "test");
        Instant latestBucket = Instant.parse("2026-11-11T06:59:00Z");
        manager.recordCandleProgress(candle(501, latestBucket));
        manager.recordCandleProgress(candle(501, latestBucket.minusSeconds(60)));

        assertEquals(latestBucket, manager.getCheckpoint(501).orElseThrow().lastCandleBucket());
    }

    @Test
    void failedCheckpointFlushRemainsDirtyAndRetriesUntilPersisted() {
        Clock clock = Clock.fixed(Instant.parse("2026-11-11T07:00:00Z"), ZoneOffset.UTC);
        CheckpointRepository repository = mock(CheckpointRepository.class);
        CheckpointManagerImpl manager = new CheckpointManagerImpl(repository, clock, "test");
        Instant tickTime = Instant.parse("2026-11-11T06:59:58Z");
        manager.recordTickProgress(tick(501, 120L, 15L, tickTime));

        doThrow(new IllegalStateException("injected database failure"))
                .doNothing()
                .when(repository).upsertBatch(anyCollection());

        manager.flushDirtyCheckpoints();
        manager.flushDirtyCheckpoints();
        manager.flushDirtyCheckpoints();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<StreamCheckpoint>> batches = ArgumentCaptor.forClass(Collection.class);
        verify(repository, times(2)).upsertBatch(batches.capture());
        StreamCheckpoint expected = manager.getCheckpoint(501).orElseThrow();
        assertEquals(List.of(expected), new ArrayList<>(batches.getAllValues().get(0)));
        assertEquals(List.of(expected), new ArrayList<>(batches.getAllValues().get(1)));
    }

    @Test
    void restartLoadsLastFlushedCheckpointAndRecoversForwardFromIt() {
        Instant restartTime = LocalDate.now(MarketTimeConstants.IST_ZONE_ID)
                .atTime(10, 0)
                .atZone(MarketTimeConstants.IST_ZONE_ID)
                .toInstant();
        Clock clock = Clock.fixed(restartTime, ZoneOffset.UTC);
        InMemoryCheckpointRepository durableRepository = new InMemoryCheckpointRepository();
        Instant durableTickTime = restartTime.minusSeconds(30 * 60L);
        CheckpointManagerImpl beforeCrash =
                new CheckpointManagerImpl(durableRepository, clock, "test");
        beforeCrash.recordTickProgress(tick(501, 120L, 15L, durableTickTime));
        beforeCrash.flushDirtyCheckpoints();

        CheckpointManagerImpl afterRestart =
                new CheckpointManagerImpl(durableRepository, clock, "test");
        afterRestart.loadExistingCheckpoints();

        Instant unflushedTickTime = durableTickTime.plusSeconds(5);
        afterRestart.recordTickProgress(tick(501, 125L, 16L, unflushedTickTime));
        // Simulate process termination: a fresh manager sees only the persisted snapshot.
        CheckpointManagerImpl restartedAgain =
                new CheckpointManagerImpl(durableRepository, clock, "test");
        restartedAgain.loadExistingCheckpoints();
        assertEquals(durableTickTime, restartedAgain.getCheckpoint(501).orElseThrow().lastTickTime());

        TradingCalendarService calendar = mock(TradingCalendarService.class);
        when(calendar.isCurrentTimeTradingWindow(MarketSegment.NSE_FNO)).thenReturn(true);
        SubscriptionRepository subscriptions = mock(SubscriptionRepository.class);
        when(subscriptions.findAllActive()).thenReturn(List.of(new SubscriptionRecord(
                UUID.randomUUID(), 501, "SYNTHETIC", "NSE", SubscriptionMode.FULL,
                SubscriptionStatus.ACTIVE, SubscriptionPriority.CRITICAL_SPOT, null, null,
                restartTime, restartTime, null
        )));
        GapDetectionService gapDetection = mock(GapDetectionService.class);
        MarketDataRecoveryServiceImpl recovery = new MarketDataRecoveryServiceImpl(
                restartedAgain,
                gapDetection,
                mock(GapRepository.class),
                mock(EodReconciliationService.class),
                mock(ReplayEngine.class),
                subscriptions,
                calendar,
                clock, mock(com.marketdata.connectivity.ownership.LiveGatewayOwnership.class)
        );

        recovery.runStartupCheckpointGapRecovery();

        verify(gapDetection).recoverTokenGap(501, durableTickTime, restartTime, "STARTUP_RECOVERY");
    }

    private static final class InMemoryCheckpointRepository implements CheckpointRepository {
        private final Map<Long, StreamCheckpoint> durable = new HashMap<>();

        @Override
        public void upsertBatch(Collection<StreamCheckpoint> checkpoints) {
            checkpoints.forEach(checkpoint -> durable.compute(checkpoint.instrumentToken(), (token, current) -> {
                if (current == null || checkpoint.lastTickTime().isAfter(current.lastTickTime())) {
                    return checkpoint;
                }
                return current;
            }));
        }

        @Override
        public Optional<StreamCheckpoint> findByToken(long instrumentToken) {
            return Optional.ofNullable(durable.get(instrumentToken));
        }

        @Override
        public List<StreamCheckpoint> findAll() {
            return List.copyOf(durable.values());
        }
    }

    private NormalizedTick tick(long token, Long volume, Long openInterest, Instant timestamp) {
        return NormalizedTick.withoutDepth(
                token,
                timestamp,
                new BigDecimal("22000.00"),
                null,
                volume,
                null,
                openInterest,
                null,
                null,
                timestamp,
                TimestampSource.EXCHANGE_WIRE
        );
    }

    private CandleBar candle(long token, Instant bucketStart) {
        return new CandleBar(token, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                100L, 15L, 1, true, false, bucketStart.plusSeconds(60));
    }
}
