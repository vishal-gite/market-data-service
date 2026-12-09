package com.marketdata.normalization.model;

public enum TimestampSource {
    EXCHANGE_WIRE,       // Valid epoch timestamp extracted directly from FULL mode binary packet
    INGRESS_FALLBACK,    // Packet mode (LTP/QUOTE/INDEX) lacked timestamp or sent 0; fell back to ingress clock
    CLAMPED_SKEW,      // Exchange timestamp was beyond permissible future drift; clamped to system UTC clock
    // Part 5 (Prompt 5 of 5) / E1, closes KI-62: the FULL-mode packet carried no genuine
    // exchange timestamp (exchangeSecs absent on the wire), so the last-traded timestamp was
    // substituted for it -- a real, independently-sourced observation, but NOT the same wire
    // field as a genuine exchange timestamp. Must never be labeled EXCHANGE_WIRE.
    LAST_TRADED_FALLBACK,
    MISSING;            // Timestamp is missing
}