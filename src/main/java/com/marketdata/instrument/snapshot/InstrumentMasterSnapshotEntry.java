package com.marketdata.instrument.snapshot;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.ProviderName;

/**
 * One instrument observed in a given snapshot run, together with the provider-native
 * identifier that produced it. Deliberately re-uses {@link CanonicalInstrumentAttributes}
 * (the same identity-attribute DTO the canonical-mapping layer already uses) rather than
 * inventing a parallel shape, since the fields needed for snapshot reconstruction are
 * identical to the fields needed for canonical identity resolution.
 */
public record InstrumentMasterSnapshotEntry(
        long id,
        UUID runId,
        ProviderName provider,
        LocalDate snapshotDate,
        String providerInstrumentId,
        CanonicalInstrumentAttributes attributes,
        Instant recordedAt
) {
}
