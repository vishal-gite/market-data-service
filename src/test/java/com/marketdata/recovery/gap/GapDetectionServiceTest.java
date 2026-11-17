package com.marketdata.recovery.gap;

import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.service.HistoricalDataService;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.publishing.service.MarketDataPublishingService;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class GapDetectionServiceTest {

    private static final long TOKEN = 12345L;
    private static final Instant START = Instant.parse("2026-11-12T04:00:00Z");
    private static final Instant END = START.plusSeconds(120);

    @Test
    void historicalFailureIsRecordedAndDoesNotSubstituteSyntheticCandles() {
        HistoricalDataService historical = mock(HistoricalDataService.class);
        InstrumentResolver instruments = mock(InstrumentResolver.class);
        MarketDataPublishingService publisher = mock(MarketDataPublishingService.class);
        GapRepository gaps = mock(GapRepository.class);
        when(instruments.resolveByToken(TOKEN)).thenReturn(Optional.empty());
        when(historical.fetchMissingGapSynchronously(TOKEN, START, END, true))
                .thenThrow(new IllegalStateException("Kite unavailable"));
        GapDetectionService service = new GapDetectionService(
                historical, mock(TimeFrameBucketResolver.class), instruments, publisher, gaps
        );

        DataGapRecord record = service.recoverTokenGap(TOKEN, START, END, "test");

        assertEquals(GapStatus.FAILED, record.status());
        assertEquals(RecoverySource.NONE, record.recoverySource());
        assertEquals(0, record.recoveredCandlesCount());
        assertEquals("Kite unavailable", record.errorMessage());
        assertTrue(record.resolvedAt() == null);
        verify(gaps).save(record);
        verify(publisher, never()).publishFinalizedCandle(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()
        );
    }

    @Test
    void syntheticBarsReturnedByHistoricalRecoveryAreNotPublished() {
        HistoricalDataService historical = mock(HistoricalDataService.class);
        InstrumentResolver instruments = mock(InstrumentResolver.class);
        MarketDataPublishingService publisher = mock(MarketDataPublishingService.class);
        GapRepository gaps = mock(GapRepository.class);
        when(instruments.resolveByToken(TOKEN)).thenReturn(Optional.empty());
        CandleBar synthetic = CandleBar.createSyntheticGap(
                TOKEN, START, START.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("100"), null
        );
        when(historical.fetchMissingGapSynchronously(TOKEN, START, END, true))
                .thenReturn(List.of(synthetic));
        GapDetectionService service = new GapDetectionService(
                historical, mock(TimeFrameBucketResolver.class), instruments, publisher, gaps
        );

        DataGapRecord record = service.recoverTokenGap(TOKEN, START, END, "test");

        assertEquals(GapStatus.FAILED, record.status());
        assertEquals(RecoverySource.NONE, record.recoverySource());
        verify(publisher, never()).publishFinalizedCandle(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()
        );
    }
}
