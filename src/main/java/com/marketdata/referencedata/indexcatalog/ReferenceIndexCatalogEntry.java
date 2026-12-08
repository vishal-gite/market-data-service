package com.marketdata.referencedata.indexcatalog;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Ties an already canonically-registered instrument (e.g. India VIX, NIFTY 50) to an
 * explicit, discoverable reference-index role (Task 2.6). Does not duplicate instrument
 * identity -- {@code canonicalInstrumentId} is the single source of truth for that, owned
 * by {@code CanonicalInstrumentMappingService}.
 */
public record ReferenceIndexCatalogEntry(
        UUID canonicalInstrumentId,
        String referenceCode,
        ReferenceIndexCategory referenceCategory,
        String description,
        Instant registeredAt
) {
    public ReferenceIndexCatalogEntry {
        Objects.requireNonNull(canonicalInstrumentId, "canonicalInstrumentId cannot be null");
        Objects.requireNonNull(referenceCode, "referenceCode cannot be null");
        Objects.requireNonNull(referenceCategory, "referenceCategory cannot be null");
    }
}
