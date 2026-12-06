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
    ERROR
}
