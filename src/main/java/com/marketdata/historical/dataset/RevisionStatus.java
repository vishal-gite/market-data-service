package com.marketdata.historical.dataset;

/**
 * Lifecycle status of a {@code research_dataset_revisions} row. A row is immutable once it
 * reaches {@link #PUBLISHED}: application code must never update it again except the single
 * permitted transition to {@link #SUPERSEDED}, performed exactly once when a later revision of
 * the same dataset is published. See
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md} section 2.
 */
public enum RevisionStatus {
    PENDING,
    PUBLISHED,
    SUPERSEDED
}
