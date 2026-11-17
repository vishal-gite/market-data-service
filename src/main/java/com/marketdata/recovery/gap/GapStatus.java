package com.marketdata.recovery.gap;

public enum GapStatus {
    DETECTED,
    RECOVERING,
    RECOVERED_HISTORICAL,
    RECOVERED_FALLBACK_IMPUTED,
    FAILED
}