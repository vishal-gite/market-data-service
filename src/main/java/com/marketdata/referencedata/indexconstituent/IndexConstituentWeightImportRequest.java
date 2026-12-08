package com.marketdata.referencedata.indexconstituent;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.UUID;

public record IndexConstituentWeightImportRequest(
        UUID constituentCanonicalInstrumentId,
        LocalDate weightObservationDate,
        BigDecimal weightPercent,
        String sourceOrganization,
        String sourceReference
) {
}
