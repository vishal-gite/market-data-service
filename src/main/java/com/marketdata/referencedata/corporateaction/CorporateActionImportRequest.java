package com.marketdata.referencedata.corporateaction;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/** Caller-facing import request for a corporate action observation (Task 2.11). */
public record CorporateActionImportRequest(
        UUID canonicalInstrumentId,
        CorporateActionType actionType,
        Instant announcementTimestamp,
        Instant sourcePublicationTimestamp,
        LocalDate exDate,
        LocalDate recordDate,
        LocalDate paymentDate,
        LocalDate effectiveDate,
        BigDecimal dividendAmount,
        String dividendCurrency,
        Integer ratioNumerator,
        Integer ratioDenominator,
        String sourceOrganization,
        String sourceReference,
        String sourceLineage
) {
}
