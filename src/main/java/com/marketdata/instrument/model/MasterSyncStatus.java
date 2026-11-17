package com.marketdata.instrument.model;

public enum MasterSyncStatus {
    PENDING,
    DOWNLOADING,
    PARSING,
    VALIDATING,
    ACTIVE,
    FAILED,
    SUPERSEDED
}