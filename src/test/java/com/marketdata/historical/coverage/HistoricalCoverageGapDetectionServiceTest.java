package com.marketdata.historical.coverage;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.candle.model.TimeFrame;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Capability E / Task 4.1: expected-trading-day reconciliation and status classification logic. */
class HistoricalCoverageGapDetectionServiceTest {

    private static final long TOKEN = 501;
    private static final String SYMBOL = "NIFTY 50";
    private static final LocalDate TRADING_DAY = LocalDate.of(2026, 1, 5); // a Monday
    private static final double THRESHOLD_RATIO = 0.9;

    private TradingDayCalculator tradingDayCalculator;
    private CoverageLedgerRepository ledgerRepository;
    private HistoricalCoverageGapDetectionService service;

    @BeforeEach
    void setUp() {
        tradingDayCalculator = mock(TradingDayCalculator.class);
        ledgerRepository = mock(CoverageLedgerRepository.class);
        service = new HistoricalCoverageGapDetectionService(tradingDayCalculator, ledgerRepository, THRESHOLD_RATIO);
    }

    @Test
    void nonTradingDayIsSkippedWithNoLedgerWrite() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(false);

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertNull(entry);
        verify(ledgerRepository, never()).upsert(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void zeroCandlesClassifiedAsMissing() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(CandleDayCount.EMPTY);

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(CoverageStatus.MISSING, entry.status());
        verify(ledgerRepository).upsert(entry);
    }

    @Test
    void candlesBelowThresholdClassifiedAsPartial() {
        // Expected = 375 one-minute candles (9:15-15:30 NSE_EQUITY session); threshold ratio 0.9 => 337.5
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(new CandleDayCount(200, Instant.parse("2026-01-05T03:45:00Z"), Instant.parse("2026-01-05T07:00:00Z")));

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(CoverageStatus.PARTIAL, entry.status());
        assertEquals(375, entry.expectedCandleCount());
        assertEquals(200, entry.candleCount());
    }

    @Test
    void candlesAtOrAboveThresholdClassifiedAsComplete() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(new CandleDayCount(375, Instant.parse("2026-01-05T03:45:00Z"), Instant.parse("2026-01-05T10:00:00Z")));

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(CoverageStatus.COMPLETE, entry.status());
    }

    @Test
    void derivativeInstrumentUsesNseFnoSegmentForTradingDayCheck() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_FNO)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(anyLong(), eq(TimeFrame.ONE_MINUTE), eq(TRADING_DAY)))
                .thenReturn(CandleDayCount.EMPTY);

        CoverageLedgerEntry entry = service.reconcileDay(256265, "NIFTY-FUT", true, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(CoverageStatus.MISSING, entry.status());
        assertEquals(true, entry.isDerivative());
        verify(tradingDayCalculator, never()).isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY);
    }

    @Test
    void reconcileRangeSkipsNonTradingDaysAndReturnsOnlyApplicableCells() {
        LocalDate saturday = LocalDate.of(2026, 1, 10);
        LocalDate sunday = LocalDate.of(2026, 1, 11);
        LocalDate monday = LocalDate.of(2026, 1, 12);

        when(tradingDayCalculator.isTradingDay(saturday, MarketSegment.NSE_EQUITY)).thenReturn(false);
        when(tradingDayCalculator.isTradingDay(sunday, MarketSegment.NSE_EQUITY)).thenReturn(false);
        when(tradingDayCalculator.isTradingDay(monday, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, monday))
                .thenReturn(new CandleDayCount(375, Instant.now(), Instant.now()));

        List<CoverageLedgerEntry> entries = service.reconcileRange(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, saturday, monday);

        assertEquals(1, entries.size());
        assertEquals(monday, entries.get(0).tradingDate());
        assertEquals(CoverageStatus.COMPLETE, entries.get(0).status());
    }

    @Test
    void findGapsDelegatesToRepository() {
        LocalDate from = LocalDate.of(2026, 1, 1);
        LocalDate to = LocalDate.of(2026, 1, 31);
        List<CoverageLedgerEntry> expected = List.of();
        when(ledgerRepository.findGaps(TOKEN, TimeFrame.ONE_MINUTE, from, to)).thenReturn(expected);

        List<CoverageLedgerEntry> actual = service.findGaps(TOKEN, TimeFrame.ONE_MINUTE, from, to);

        assertEquals(expected, actual);
    }

    @Test
    void reconcileJobCompletionTagsWrittenRowsWithJobLineage() {
        java.util.UUID jobId = java.util.UUID.randomUUID();
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(new CandleDayCount(375, Instant.now(), Instant.now()));

        service.reconcileJobCompletion(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY, TRADING_DAY, jobId);

        org.mockito.ArgumentCaptor<CoverageLedgerEntry> captor = org.mockito.ArgumentCaptor.forClass(CoverageLedgerEntry.class);
        verify(ledgerRepository).upsert(captor.capture());
        assertEquals(com.marketdata.historical.coverage.CoverageSource.JOB_COMPLETION, captor.getValue().source());
        assertEquals(jobId, captor.getValue().sourceJobId());
    }

    @Test
    void reconcileJobCompletionNeverThrowsEvenWhenRepositoryFails() {
        java.util.UUID jobId = java.util.UUID.randomUUID();
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY))
                .thenThrow(new RuntimeException("calendar unavailable"));

        // Must not throw -- a ledger reconciliation failure can never affect the backfill job's own outcome.
        service.reconcileJobCompletion(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY, TRADING_DAY, jobId);
    }

    @Test
    void scheduledReconcileDayDefaultsToScheduledSourceWithNoJobId() {
        when(tradingDayCalculator.isTradingDay(TRADING_DAY, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(ledgerRepository.countCandlesForDay(TOKEN, TimeFrame.ONE_MINUTE, TRADING_DAY))
                .thenReturn(CandleDayCount.EMPTY);

        CoverageLedgerEntry entry = service.reconcileDay(TOKEN, SYMBOL, false, TimeFrame.ONE_MINUTE, TRADING_DAY);

        assertEquals(com.marketdata.historical.coverage.CoverageSource.SCHEDULED, entry.source());
        assertNull(entry.sourceJobId());
    }
}
