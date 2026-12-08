package com.marketdata.referencedata.indexcatalog;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ReferenceIndexCatalogRepository {

    /** Idempotent: registering the same {@code referenceCode} twice is a no-op. */
    void registerIfAbsent(UUID canonicalInstrumentId, String referenceCode, ReferenceIndexCategory category, String description);

    Optional<ReferenceIndexCatalogEntry> findByReferenceCode(String referenceCode);

    List<ReferenceIndexCatalogEntry> findAll();
}
