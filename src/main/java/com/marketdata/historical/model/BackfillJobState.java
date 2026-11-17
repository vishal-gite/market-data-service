package com.marketdata.historical.model;

public enum BackfillJobState {
    SUBMITTED,
    IN_PROGRESS,
    COMPLETED,
    PARTIALLY_FAILED,
    FAILED,
    CANCELLED
}