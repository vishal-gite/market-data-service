package com.marketdata.instrument.canonical;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * A single, versioned record of "this provider's native instrument id currently
 * resolves to this canonical instrument". Rows are never mutated after creation:
 * superseding/revoking a mapping sets {@code effectiveTo}/{@code mappingStatus} on
 * the OLD row (via the repository) and this new record represents either the new
 * active row or an immutable historical snapshot of a prior one.
 *
 * <p>{@code canonicalInstrumentId} is {@code null} exactly when
 * {@code validationStatus != VALID}: a structurally invalid registration request
 * is still persisted here (for audit/quarantine purposes), but — since the
 * database never stores an invalid {@code canonical_instruments} row — there is
 * no canonical instrument to point at.
 */
public record ProviderInstrumentMapping(
        long id,
        ProviderName provider,
        String providerInstrumentId,
        UUID canonicalInstrumentId,
        String exchange,
        String segment,
        long mappingVersion,
        Instant effectiveFrom,
        Instant effectiveTo,
        MappingSource mappingSource,
        MappingStatus mappingStatus,
        ValidationStatus validationStatus,
        List<String> validationViolations,
        Instant createdAt
) {
    public ProviderInstrumentMapping {
        Objects.requireNonNull(provider, "provider cannot be null");
        Objects.requireNonNull(providerInstrumentId, "providerInstrumentId cannot be null");
        Objects.requireNonNull(mappingSource, "mappingSource cannot be null");
        Objects.requireNonNull(mappingStatus, "mappingStatus cannot be null");
        Objects.requireNonNull(validationStatus, "validationStatus cannot be null");
        validationViolations = validationViolations == null ? List.of() : List.copyOf(validationViolations);
        if (providerInstrumentId.isBlank()) {
            throw new IllegalArgumentException("providerInstrumentId cannot be blank");
        }
        if (mappingVersion <= 0) {
            throw new IllegalArgumentException("mappingVersion must be strictly positive");
        }
    }

    /**
     * Whether this mapping is currently resolvable: it must be the active,
     * validated, currently-in-window mapping of record. This is the single
     * source of truth for "must not silently resolve to a different/expired
     * instrument" — callers must never bypass this check.
     */
    public boolean isResolvableAt(Instant asOf) {
        if (mappingStatus != MappingStatus.ACTIVE || validationStatus != ValidationStatus.VALID || canonicalInstrumentId == null) {
            return false;
        }
        if (asOf.isBefore(effectiveFrom)) {
            return false;
        }
        return effectiveTo == null || asOf.isBefore(effectiveTo);
    }
}
