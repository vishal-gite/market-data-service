package com.marketdata.referencedata.indexconstituent;

import com.marketdata.referencedata.common.ReferenceAvailabilityStatus;
import com.marketdata.referencedata.common.ReferenceValidationStatus;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

/**
 * One effective-dated membership window of a constituent in an index (Task 2.12).
 * {@code effectiveTo == null} means still a current member as of the latest known
 * membership observation -- never implicitly extended into the future beyond that.
 */
public record IndexConstituentMembership(
        long id,
        String indexCode,
        UUID constituentCanonicalInstrumentId,
        String constituentSymbol,
        LocalDate effectiveFrom,
        LocalDate effectiveTo,
        Instant announcementTimestamp,
        Instant membershipObservedAt,
        String sourceOrganization,
        String sourceReference,
        int revision,
        ReferenceValidationStatus validationStatus,
        ReferenceAvailabilityStatus availabilityStatus
) {
    public IndexConstituentMembership {
        Objects.requireNonNull(indexCode, "indexCode cannot be null");
        Objects.requireNonNull(constituentCanonicalInstrumentId, "constituentCanonicalInstrumentId cannot be null");
        Objects.requireNonNull(effectiveFrom, "effectiveFrom cannot be null");
        Objects.requireNonNull(membershipObservedAt, "membershipObservedAt cannot be null");
        Objects.requireNonNull(sourceOrganization, "sourceOrganization cannot be null");
        Objects.requireNonNull(validationStatus, "validationStatus cannot be null");
        Objects.requireNonNull(availabilityStatus, "availabilityStatus cannot be null");
    }

    public boolean isCurrent() {
        return effectiveTo == null;
    }
}
