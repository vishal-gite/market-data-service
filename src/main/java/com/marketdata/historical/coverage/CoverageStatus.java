package com.marketdata.historical.coverage;

/**
 * Per-day completeness state for a single (instrument, timeframe, trading date) cell in the
 * {@link CoverageLedgerRepository}. Capability E (historical data coverage ledger and gap
 * detection) — see {@code docs/service-1-audit/FUTURE_CAPABILITY_RECOMMENDATIONS.md}.
 */
public enum CoverageStatus {
    /** Persisted candle count meets or exceeds the expected-completeness threshold for the session. */
    COMPLETE,
    /** At least one candle is present, but fewer than the expected-completeness threshold. */
    PARTIAL,
    /** No candles persisted at all for a trading day that was expected to have data. */
    MISSING
}
