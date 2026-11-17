package com.marketdata.normalization.model;

public enum TimestampSource {
    EXCHANGE_WIRE,       // Valid epoch timestamp extracted directly from FULL mode binary packet
    INGRESS_FALLBACK,    // Packet mode (LTP/QUOTE/INDEX) lacked timestamp or sent 0; fell back to ingress clock
    CLAMPED_SKEW,      // Exchange timestamp was beyond permissible future drift; clamped to system UTC clock
    MISSING;            // Timestamp is missing
}