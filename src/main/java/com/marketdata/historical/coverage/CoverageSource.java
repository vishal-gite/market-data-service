package com.marketdata.historical.coverage;

/**
 * Identifies which reconciliation path wrote a {@link CoverageLedgerEntry}: the pre-existing
 * scheduled sweep ({@link #SCHEDULED}), or a synchronous reconciliation triggered immediately on
 * backfill-job completion ({@link #JOB_COMPLETION}), added in Batch 4.2.
 */
public enum CoverageSource {
    SCHEDULED,
    JOB_COMPLETION
}
