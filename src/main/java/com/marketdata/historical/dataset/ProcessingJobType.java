package com.marketdata.historical.dataset;

/**
 * Type of a {@code dataset_processing_jobs} execution. Phase 5.1 only tracks job lifecycle;
 * the Flink-based {@code TIMEFRAME_DERIVATION} and {@code CORRECTION_RECONCILIATION} jobs
 * themselves are Phase 5.2/5.3 work (not implemented here).
 */
public enum ProcessingJobType {
    TIMEFRAME_DERIVATION,
    CORRECTION_RECONCILIATION,
    COMPACTION_EXTENSION
}
