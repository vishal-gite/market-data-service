package com.marketdata.instrument.canonical;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Core business logic for registering, validating, and resolving canonical
 * instrument identity and provider mappings (Phase 1 mandate).
 */
public interface CanonicalInstrumentMappingService {

    /**
     * Registers (or re-affirms) that {@code request.providerInstrumentId()} on
     * {@code request.provider()} identifies the instrument described by
     * {@code request.attributes()}.
     *
     * <ul>
     *   <li>If no canonical instrument with the derived id exists yet, one is created.
     *   <li>If no active mapping exists for (provider, providerInstrumentId), one is created.
     *   <li>If an active mapping already exists and points at the SAME canonical id, the call
     *       is an idempotent no-op (duplicate mapping — no new version, no error).
     *   <li>If an active mapping already exists but points at a DIFFERENT canonical id, the old
     *       mapping is superseded (effectiveTo = now, status = SUPERSEDED) and a new, higher
     *       mapping version is inserted (mapping update / version transition).
     *   <li>If {@code request.attributes()} fails structural validation, the row is still
     *       persisted (for audit) but with {@code validationStatus = INVALID}; it is never
     *       resolvable (invalid mapping).
     * </ul>
     */
    MappingRegistrationResult registerMapping(MappingRegistrationRequest request);

    /**
     * Resolves the canonical instrument id currently backing (provider, providerInstrumentId)
     * as of {@code asOf}, or empty if unknown, expired, invalid, or revoked. Never fabricates
     * an identity (unknown provider token case).
     */
    Optional<UUID> resolveCanonicalId(ProviderName provider, String providerInstrumentId, Instant asOf);

    /** Builds the full current mapping snapshot (every currently-resolvable mapping), tagged with the current sync version. */
    MappingSnapshot buildFullSnapshot();

    /** Builds the incremental delta since {@code baseVersion}, or empty if there is nothing new. */
    Optional<MappingDelta> buildDeltaSince(long baseVersion);

    /** The sync version the service's backing store is currently at. */
    long currentSyncVersion();
}
