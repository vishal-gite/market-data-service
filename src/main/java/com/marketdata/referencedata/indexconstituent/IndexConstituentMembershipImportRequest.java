package com.marketdata.referencedata.indexconstituent;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record IndexConstituentMembershipImportRequest(
        UUID constituentCanonicalInstrumentId,
        String constituentSymbol,
        LocalDate effectiveFrom,
        Instant announcementTimestamp,
        Instant membershipObservedAt,
        String sourceOrganization,
        String sourceReference
) {
}
