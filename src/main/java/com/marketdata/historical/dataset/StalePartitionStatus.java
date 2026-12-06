package com.marketdata.historical.dataset;

/**
 * Lifecycle status of a {@code stale_candle_partitions} row, keyed by the stable
 * (instrument_token, trading_date, timeframe) identity rather than any timestamp. See
 * {@code docs/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md} Part 2, section 2.1.
 */
public enum StalePartitionStatus {
    PENDING_REPROCESS,
    REPROCESSING,
    RECONCILED
}
