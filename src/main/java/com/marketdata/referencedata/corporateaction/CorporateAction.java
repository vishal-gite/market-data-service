package com.marketdata.referencedata.corporateaction;

import com.marketdata.referencedata.common.ReferenceValidationStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

/**
 * One revision of a corporate action affecting a canonically-identified instrument
 * (Task 2.11). {@code sourcePublicationTimestamp} is the point-in-time-correctness anchor:
 * a query "as of T" must never return a row whose {@code sourcePublicationTimestamp} is
 * after T, even if its {@code exDate}/{@code effectiveDate} already fell before T (corporate
 * actions are frequently announced well in advance of, or sometimes corrected/clarified
 * after, their nominal dates).
 */
public record CorporateAction(
        long id,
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
        int revision,
        CorporateActionCancellationStatus cancellationStatus,
        ReferenceValidationStatus validationStatus,
        String sourceLineage
) {
    public CorporateAction {
        Objects.requireNonNull(canonicalInstrumentId, "canonicalInstrumentId cannot be null");
        Objects.requireNonNull(actionType, "actionType cannot be null");
        Objects.requireNonNull(sourcePublicationTimestamp, "sourcePublicationTimestamp cannot be null");
        Objects.requireNonNull(sourceOrganization, "sourceOrganization cannot be null");
        Objects.requireNonNull(cancellationStatus, "cancellationStatus cannot be null");
        Objects.requireNonNull(validationStatus, "validationStatus cannot be null");
        Objects.requireNonNull(sourceLineage, "sourceLineage cannot be null");
    }
}
