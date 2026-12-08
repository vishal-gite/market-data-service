package com.marketdata.referencedata.indexconstituent;

import com.marketdata.referencedata.common.ReferenceValidationStatus;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

/** One point-in-time weight observation for an index constituent (Task 2.12). */
public record IndexConstituentWeight(
        long id,
        String indexCode,
        UUID constituentCanonicalInstrumentId,
        LocalDate weightObservationDate,
        BigDecimal weightPercent,
        String sourceOrganization,
        String sourceReference,
        int revision,
        ReferenceValidationStatus validationStatus
) {
    public IndexConstituentWeight {
        Objects.requireNonNull(indexCode, "indexCode cannot be null");
        Objects.requireNonNull(constituentCanonicalInstrumentId, "constituentCanonicalInstrumentId cannot be null");
        Objects.requireNonNull(weightObservationDate, "weightObservationDate cannot be null");
        Objects.requireNonNull(weightPercent, "weightPercent cannot be null");
        Objects.requireNonNull(sourceOrganization, "sourceOrganization cannot be null");
        Objects.requireNonNull(validationStatus, "validationStatus cannot be null");
    }
}
