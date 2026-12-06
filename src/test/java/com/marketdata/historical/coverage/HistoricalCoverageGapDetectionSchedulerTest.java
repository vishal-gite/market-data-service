package com.marketdata.historical.coverage;

import com.marketdata.candle.model.TimeFrame;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Capability E / Task 4.1: scheduled reconciliation wiring. */
class HistoricalCoverageGapDetectionSchedulerTest {

    @Test
    void reconcilesEveryBackfilledInstrumentTimeframePairOverLookbackWindow() {
        HistoricalCoverageGapDetectionService service = mock(HistoricalCoverageGapDetectionService.class);
        when(service.instrumentsUnderCoverage()).thenReturn(List.of(
                new BackfilledInstrument(501, "NIFTY 50", false, TimeFrame.ONE_MINUTE),
                new BackfilledInstrument(256265, "NIFTY-FUT", true, TimeFrame.FIVE_MINUTE)
        ));
        when(service.reconcileRange(
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyBoolean(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()
        )).thenReturn(List.of());

        HistoricalCoverageGapDetectionScheduler scheduler =
                new HistoricalCoverageGapDetectionScheduler(service, 30);
        scheduler.reconcileCoverage();

        LocalDate today = LocalDate.now(java.time.ZoneId.of("Asia/Kolkata"));
        LocalDate from = today.minusDays(30);
        verify(service).reconcileRange(501, "NIFTY 50", false, TimeFrame.ONE_MINUTE, from, today);
        verify(service).reconcileRange(256265, "NIFTY-FUT", true, TimeFrame.FIVE_MINUTE, from, today);
    }

    @Test
    void noInstrumentsMeansNoReconciliationCalls() {
        HistoricalCoverageGapDetectionService service = mock(HistoricalCoverageGapDetectionService.class);
        when(service.instrumentsUnderCoverage()).thenReturn(List.of());

        HistoricalCoverageGapDetectionScheduler scheduler =
                new HistoricalCoverageGapDetectionScheduler(service, 30);
        scheduler.reconcileCoverage();

        verify(service, never()).reconcileRange(
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyBoolean(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }
}
