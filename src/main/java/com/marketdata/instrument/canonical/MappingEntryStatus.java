package com.marketdata.instrument.canonical;

/**
 * Status of one entry within a {@link MappingSnapshot}/{@link MappingDelta} as pushed to the
 * Rust sidecar. Mirrors {@code rust/sidecar/src/protocol.rs}'s {@code MappingEntryStatus}.
 */
public enum MappingEntryStatus {
    ACTIVE,
    REVOKED
}
