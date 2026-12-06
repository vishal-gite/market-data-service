package com.marketdata.historical.manifest;

/**
 * Observable result of a single {@link DatasetManifestService#publishReliably(java.util.UUID)}
 * call. Intentionally distinct from {@link DatasetManifestPublicationStatus} (the durable,
 * persisted row state): this outcome describes what *this particular call* did, while the
 * persisted status describes the durable truth that survives restarts.
 */
public enum DatasetManifestPublicationOutcome {
    /** A Kafka send was attempted; its async result will update the durable publication row. */
    PUBLISH_ATTEMPTED,

    /** Skipped: a publication for this exact logical identity was already confirmed published. */
    ALREADY_PUBLISHED,

    /** No-op: this {@link DatasetManifestService} instance has no reliability collaborators wired. */
    NOT_CONFIGURED,

    /** Unexpected failure (e.g. manifest assembly itself failed) before any Kafka send was attempted. */
    ERROR,

    /** Part 1 residual remediation (item 2): reconciliation ran, but the manifest is still not
     * ready for {@code DATASET_READY} (see {@link DatasetManifestEventFactory}). No publish was
     * attempted; the row remains eligible for the next sweep. */
    NOT_YET_READY,

    /** Part 1 residual remediation (item 2): reconciliation found the manifest now ready and a
     * {@code DATASET_READY} (re)publish was attempted; its async result will update the durable
     * {@code dataset_ready_published} flag. */
    READY_PUBLISH_ATTEMPTED
}
