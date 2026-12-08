package com.marketdata.referencedata.rate;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

/**
 * Caller-supplied request to import/validate one risk-free rate observation (Task 2.7).
 * Deliberately excludes system-assigned fields ({@code revision}, {@code retrievalTimestamp},
 * {@code validationStatus}) -- those are determined by
 * {@link RiskFreeRateService#importObservation}, not the caller, so a caller can never
 * fabricate an authoritative revision number or bypass validation.
 */
public record RiskFreeRateImportRequest(
        String seriesId,
        String sourceOrganization,
        String sourceSeriesId,
        String currency,
        RateCategory rateCategory,
        String tenor,
        LocalDate observationDate,
        LocalDate effectiveDate,
        Instant publicationTimestamp,
        Instant availabilityTimestamp,
        BigDecimal observedRate,
        String rateUnits,
        String quotingConvention,
        String sourceReference,
        String sourceLineage
) {
    public RiskFreeRateImportRequest {
        Objects.requireNonNull(seriesId, "seriesId cannot be null");
        Objects.requireNonNull(sourceOrganization, "sourceOrganization cannot be null");
        Objects.requireNonNull(currency, "currency cannot be null");
        Objects.requireNonNull(rateCategory, "rateCategory cannot be null");
        Objects.requireNonNull(observationDate, "observationDate cannot be null");
        Objects.requireNonNull(effectiveDate, "effectiveDate cannot be null");
        Objects.requireNonNull(availabilityTimestamp, "availabilityTimestamp cannot be null");
        Objects.requireNonNull(observedRate, "observedRate cannot be null");
        Objects.requireNonNull(sourceLineage, "sourceLineage cannot be null");
    }
}
