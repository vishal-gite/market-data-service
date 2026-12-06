package com.marketdata.historical.dataset;

/**
 * Event type for a {@code research_dataset_revision} publication, per
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 7.1.
 */
public enum ResearchDatasetRevisionEventType {
    REVISION_PUBLISHED,
    REVISION_SUPERSEDED
}
