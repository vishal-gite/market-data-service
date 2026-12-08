package com.marketdata.referencedata.indexcatalog;

import java.util.UUID;

/**
 * Narrow seam hooked into provider instrument-master sync (mirrors
 * {@code InstrumentContractSpecHistoryRecorder}): tags a just-registered canonical INDEX
 * instrument as a reference index if its trading symbol matches the configured benchmark
 * universe. Seeding failures must never fail canonical instrument registration.
 */
public interface ReferenceIndexCatalogSeeder {

    void seedIfBenchmark(UUID canonicalInstrumentId, String tradingSymbol);
}
