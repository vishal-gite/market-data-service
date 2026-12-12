package com.marketdata.referencedata.rate;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;

/**
 * Service 1's risk-free rate reference-data capability (Task 2.7): validated import plus
 * point-in-time lookup. Service 1 never computes a pricing-model-specific discount rate --
 * it preserves the source rate and its quoting convention; converting it belongs downstream.
 */
public interface RiskFreeRateService {

    /**
     * Validates and idempotently imports one observation. Rows with an unrecognized
     * {@code rateUnits} value are still persisted (for audit) but marked INVALID, exactly
     * like {@code CanonicalInstrumentMappingService}'s invalid-mapping handling -- an
     * INVALID row is never returned by {@link #resolveAsOf}.
     */
    RiskFreeRateObservation importObservation(RiskFreeRateImportRequest request);

    /**
     * Resolves the latest observation of {@code seriesId} known as of
     * {@code asOfKnowledgeTimestamp}, classified against {@code maxAge} freshness policy.
     * Never returns an observation published after {@code asOfKnowledgeTimestamp}.
     */
    RiskFreeRateLookupResult resolveAsOf(String seriesId, Instant asOfKnowledgeTimestamp, Duration maxAge);
    RiskFreeRateLookupResult resolveObservationAsOf(String seriesId, LocalDate observationDate, Instant knownBy, Duration maxAge);
}
