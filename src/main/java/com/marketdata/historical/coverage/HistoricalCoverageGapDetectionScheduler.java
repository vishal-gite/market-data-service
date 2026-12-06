package com.marketdata.historical.coverage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneId;

/**
 * Capability E — scheduled reconciliation of historical candle coverage for every
 * (instrument, timeframe) pair that has ever had a historical backfill job submitted. Runs daily
 * after the instrument-mapping sync jobs (08:05/08:10 IST), reconciling a rolling lookback window
 * so newly-completed trading days and any newly-discovered gaps are captured without requiring a
 * manual trigger.
 *
 * <p>Batch 4.2: reconciles every timeframe a given instrument has actually been backfilled at
 * (previously hardcoded to 1-minute only), and remains a safety net alongside the synchronous
 * job-completion reconciliation in {@code BackfillWorker} — both writers share the same ledger
 * upsert key, so this sweep simply re-confirms (or corrects) what job completion already wrote.
 */
@Component
public class HistoricalCoverageGapDetectionScheduler {

    private static final Logger log = LoggerFactory.getLogger(HistoricalCoverageGapDetectionScheduler.class);
    private static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");

    private final HistoricalCoverageGapDetectionService gapDetectionService;
    private final int lookbackDays;

    public HistoricalCoverageGapDetectionScheduler(
            HistoricalCoverageGapDetectionService gapDetectionService,
            @Value("${marketdata.historical.coverage.lookback-days:30}") int lookbackDays
    ) {
        this.gapDetectionService = gapDetectionService;
        this.lookbackDays = lookbackDays;
    }

    @Scheduled(cron = "0 20 8 * * MON-FRI", zone = "Asia/Kolkata")
    public void reconcileCoverage() {
        LocalDate today = LocalDate.now(IST_ZONE);
        LocalDate from = today.minusDays(lookbackDays);

        var instruments = gapDetectionService.instrumentsUnderCoverage();
        int gapsFound = 0;
        for (BackfilledInstrument instrument : instruments) {
            var entries = gapDetectionService.reconcileRange(
                    instrument.instrumentToken(), instrument.tradingSymbol(), instrument.isDerivative(),
                    instrument.timeframe(), from, today
            );
            gapsFound += (int) entries.stream().filter(e -> e.status() != CoverageStatus.COMPLETE).count();
        }
        log.info("Historical coverage gap-detection reconciled {} (instrument, timeframe) pairs over [{}, {}]; {} non-complete cells found",
                instruments.size(), from, today, gapsFound);
    }
}
