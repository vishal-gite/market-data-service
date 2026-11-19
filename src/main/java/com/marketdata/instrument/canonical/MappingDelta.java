package com.marketdata.instrument.canonical;

import java.util.List;

/** Incremental mapping-table update from {@code baseVersion} to {@code newVersion}. */
public record MappingDelta(long baseVersion, long newVersion, List<MappingSnapshotEntry> entries) {
    public MappingDelta {
        entries = List.copyOf(entries);
    }
}
