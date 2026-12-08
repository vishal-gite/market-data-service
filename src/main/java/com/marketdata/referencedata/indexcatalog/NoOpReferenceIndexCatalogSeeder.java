package com.marketdata.referencedata.indexcatalog;

import java.util.UUID;

/** Default no-op seeder: preserves existing behaviour wherever reference-index seeding is not wired in. */
public class NoOpReferenceIndexCatalogSeeder implements ReferenceIndexCatalogSeeder {

    public static final NoOpReferenceIndexCatalogSeeder INSTANCE = new NoOpReferenceIndexCatalogSeeder();

    @Override
    public void seedIfBenchmark(UUID canonicalInstrumentId, String tradingSymbol) {
        // Intentionally no-op.
    }
}
