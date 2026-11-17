package com.marketdata.recovery.reconciliation;

public enum DiscrepancyType {
    MISSING_LOCAL_BAR,
    SYNTHETIC_BAR_REPLACED,
    OHLC_PRICE_VARIANCE,
    VOLUME_VARIANCE,
    OPEN_INTEREST_VARIANCE
}