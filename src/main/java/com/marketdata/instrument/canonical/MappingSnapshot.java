package com.marketdata.instrument.canonical;

import java.util.List;

/** Full mapping-table snapshot at a given sync version — the Java->Rust "initial load/recovery" payload. */
public record MappingSnapshot(long version, List<MappingSnapshotEntry> entries) {
    public MappingSnapshot {
        entries = List.copyOf(entries);
    }
}
