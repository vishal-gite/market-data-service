package com.marketdata.referencedata.rate;

import com.marketdata.referencedata.common.ReferenceAvailabilityStatus;
import com.marketdata.referencedata.common.ReferenceValidationStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

/**
 * A single point-in-time risk-free/reference interest rate observation (Task 2.7).
 *
 * <p>{@code availabilityTimestamp} is the field point-in-time lookups filter on: it is the
 * conservative instant at which the system considers this observation to have genuinely
 * become knowable, and is NEVER assumed to be midnight of {@code observationDate} merely
 * because the source only published a date. Where the source's exact publication time is
 * unknown, callers must supply a documented conservative default (see
 * {@link RiskFreeRateImportRequest}) rather than fabricating precision that does not exist.
 *
 * @param seriesId            stable logical series identity, e.g. {@code "RBI_91D_TBILL_YIELD"}
 * @param sourceOrganization  e.g. {@code "RBI"}
 * @param sourceSeriesId      the organization's own series/code for this rate
 * @param currency            ISO 4217 code, e.g. {@code "INR"}
 * @param rateCategory        quoting-convention family; see {@link RateCategory}
 * @param tenor               e.g. {@code "91D"}, {@code "OVERNIGHT"}
 * @param observationDate     the date the rate describes
 * @param effectiveDate       the date the rate is understood to apply from (may equal
 *                            {@code observationDate} when the source does not distinguish them)
 * @param publicationTimestamp the source's own stated publication instant, or {@code null}
 *                             if the source only published a date, not a precise time
 * @param availabilityTimestamp conservative "known available as of" instant used for
 *                              point-in-time lookups
 * @param observedRate         the rate exactly as published by the source (no conversion)
 * @param rateUnits             e.g. {@code "PERCENT_PER_ANNUM"}
 * @param quotingConvention     e.g. {@code "SIMPLE_ANNUALIZED"}, {@code "DISCOUNT_YIELD"}
 * @param sourceReference       URL or document identifier for the published rate
 * @param retrievalTimestamp    when Service 1 actually retrieved/imported this observation
 * @param revision              increasing per {@code (seriesId, observationDate)}; a later
 *                              revision never silently overwrites an earlier one already
 *                              referenced by an immutable research dataset
 * @param validationStatus      see {@link ReferenceValidationStatus}
 * @param availabilityStatus    see {@link ReferenceAvailabilityStatus}; computed at query time
 *                              relative to a freshness policy, not stored as a fixed value
 * @param sourceLineage         free-form provenance tag, e.g. {@code "RBI_DBIE_MANUAL_IMPORT"}
 */
public record RiskFreeRateObservation(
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
        Instant retrievalTimestamp,
        int revision,
        ReferenceValidationStatus validationStatus,
        ReferenceAvailabilityStatus availabilityStatus,
        String sourceLineage
) {
    public RiskFreeRateObservation {
        Objects.requireNonNull(seriesId, "seriesId cannot be null");
        Objects.requireNonNull(sourceOrganization, "sourceOrganization cannot be null");
        Objects.requireNonNull(currency, "currency cannot be null");
        Objects.requireNonNull(rateCategory, "rateCategory cannot be null");
        Objects.requireNonNull(observationDate, "observationDate cannot be null");
        Objects.requireNonNull(effectiveDate, "effectiveDate cannot be null");
        Objects.requireNonNull(availabilityTimestamp, "availabilityTimestamp cannot be null");
        Objects.requireNonNull(observedRate, "observedRate cannot be null");
        Objects.requireNonNull(rateUnits, "rateUnits cannot be null");
        Objects.requireNonNull(quotingConvention, "quotingConvention cannot be null");
        if (revision < 1) {
            throw new IllegalArgumentException("revision must be >= 1");
        }
    }
}
