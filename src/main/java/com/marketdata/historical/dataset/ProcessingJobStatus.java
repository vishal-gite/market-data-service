package com.marketdata.historical.dataset;

/**
 * Lifecycle status of a {@code dataset_processing_jobs} row. Deliberately independent of
 * {@code historical_backfill_jobs.state} and {@code research_dataset_revisions.status} — a
 * processing job failing must never mutate either of those. See
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md} section 6.
 */
public enum ProcessingJobStatus {
    RUNNING,
    COMPLETED,
    FAILED
}
