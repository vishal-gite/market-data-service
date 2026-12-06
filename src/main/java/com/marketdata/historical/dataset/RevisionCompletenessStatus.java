package com.marketdata.historical.dataset;

/**
 * Coverage completeness of a {@code research_dataset_revisions} row. Deliberately a distinct
 * two-value type from {@code com.marketdata.historical.manifest.DatasetCompletenessStatus}
 * (which also has a {@code FAILED} outcome) — a research dataset revision is only ever
 * published once it has <i>some</i> deterministic content; a failed generation attempt never
 * reaches a revision row at all (the {@code dataset_processing_jobs} row simply becomes
 * {@link ProcessingJobStatus#FAILED}). See
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md}.
 */
public enum RevisionCompletenessStatus {
    COMPLETE,
    PARTIAL
}
