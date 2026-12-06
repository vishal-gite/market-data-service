package com.marketdata.historical.manifest;

/** Event types defined in {@code docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md} §2. */
public enum DatasetManifestEventType {
    DATASET_READY,
    JOB_COMPLETED,
    JOB_FAILED
}
