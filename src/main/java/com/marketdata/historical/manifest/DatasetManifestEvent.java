package com.marketdata.historical.manifest;

import java.time.Instant;
import java.util.UUID;

/**
 * Common event envelope per {@code docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md} §2: "eventId
 * (UUID), eventType, datasetId, datasetVersion, jobId, emittedAt, and a manifest payload".
 */
public record DatasetManifestEvent(
        UUID eventId,
        DatasetManifestEventType eventType,
        String datasetId,
        int datasetVersion,
        java.util.UUID jobId,
        Instant emittedAt,
        DatasetManifest manifest
) {}
