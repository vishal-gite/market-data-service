package com.marketdata.historical.manifest;

import com.marketdata.historical.coverage.CoverageStatus;

import java.time.LocalDate;

/**
 * One trading-day coverage gap for the dataset's instrument/timeframe, as reconciled in
 * {@code historical_coverage_ledger} (Batch 4.2). Populated in {@link DatasetManifest#missingDataSummary()}
 * (Batch 4.3) — this is the verified, non-fabricated replacement for the previously-omitted
 * {@code missingDataSummary} field: every entry here reflects an actual reconciled ledger row,
 * never a guess.
 */
public record DatasetManifestGap(
        LocalDate tradingDate,
        CoverageStatus status,
        int candleCount,
        int expectedCandleCount
) {
}
