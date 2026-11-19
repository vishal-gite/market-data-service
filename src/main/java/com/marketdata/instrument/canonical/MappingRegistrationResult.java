package com.marketdata.instrument.canonical;

/**
 * Result of {@code CanonicalInstrumentMappingService#registerMapping}.
 *
 * @param mapping              the mapping row now of record for (provider, providerInstrumentId)
 *                             — either the freshly created/superseding row, or the pre-existing
 *                             row unchanged if the request was an idempotent duplicate.
 * @param canonicalInstrument  the canonical instrument the mapping resolves to.
 * @param isNewCanonicalInstrument whether this call caused a brand-new canonical instrument row
 *                                 to be created (false if an existing one was reused).
 * @param isNewMappingVersion  whether this call created a new mapping version (false for an
 *                             idempotent duplicate re-registration).
 * @param syncLogVersion       the {@code mapping_sync_log} version assigned to this change, or
 *                             the prior active mapping's version if nothing changed (no new sync
 *                             log row for idempotent duplicates).
 */
public record MappingRegistrationResult(
        ProviderInstrumentMapping mapping,
        CanonicalInstrument canonicalInstrument,
        boolean isNewCanonicalInstrument,
        boolean isNewMappingVersion,
        long syncLogVersion
) {
}
