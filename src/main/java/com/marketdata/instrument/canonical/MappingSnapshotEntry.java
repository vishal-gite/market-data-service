package com.marketdata.instrument.canonical;

import java.util.Objects;

/** One entry within a {@link MappingSnapshot}/{@link MappingDelta}. */
public record MappingSnapshotEntry(
        ProviderName provider,
        String providerInstrumentId,
        String canonicalInstrumentId,
        MappingEntryStatus status
) {
    public MappingSnapshotEntry {
        Objects.requireNonNull(provider, "provider cannot be null");
        Objects.requireNonNull(providerInstrumentId, "providerInstrumentId cannot be null");
        Objects.requireNonNull(status, "status cannot be null");
    }
}
