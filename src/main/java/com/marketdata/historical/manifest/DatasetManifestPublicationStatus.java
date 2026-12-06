package com.marketdata.historical.manifest;

/**
 * Durable, persisted state of a single logical dataset-manifest publication, keyed by
 * {@code (job_id, dataset_version, completeness_status)}. See {@code dataset_manifest_publications}
 * migration and {@link DatasetManifestPublicationRepository}.
 */
public enum DatasetManifestPublicationStatus {
    /** Publication intent recorded; the Kafka send has been attempted but not yet confirmed. */
    PENDING,

    /** The Kafka broker acknowledged every derived event for this manifest. Terminal; never re-sent. */
    PUBLISHED,

    /** The most recent attempt failed. Eligible for retry by the recovery scheduler. */
    FAILED
}
