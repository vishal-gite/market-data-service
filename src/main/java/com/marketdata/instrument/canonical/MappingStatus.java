package com.marketdata.instrument.canonical;

/**
 * Administrative lifecycle status of a {@link ProviderInstrumentMapping} row.
 * This is orthogonal to {@link ValidationStatus}: a mapping can be ACTIVE yet
 * INVALID (kept for audit, but never resolvable — see
 * {@code CanonicalInstrumentMappingServiceImpl#resolveCanonicalId}).
 */
public enum MappingStatus {
    /** Currently the mapping of record for this (provider, providerInstrumentId). */
    ACTIVE,
    /** Replaced by a newer mapping version for the same (provider, providerInstrumentId). */
    SUPERSEDED,
    /** Administratively time-boxed out (effectiveTo reached) without a replacement. */
    EXPIRED,
    /** Manually revoked (e.g. provider data error, incorrect registration). */
    REVOKED
}
