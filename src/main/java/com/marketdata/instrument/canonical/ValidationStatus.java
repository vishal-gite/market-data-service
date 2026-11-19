package com.marketdata.instrument.canonical;

/**
 * Structural-validity status of a {@link ProviderInstrumentMapping}/{@link CanonicalInstrument}
 * pair at registration time. Only {@link #VALID} mappings ever resolve a canonical id;
 * {@link #INVALID} rows are retained purely for audit (mandate: "unknown instruments are
 * rejected or quarantined").
 */
public enum ValidationStatus {
    VALID,
    INVALID,
    PENDING_VALIDATION
}
