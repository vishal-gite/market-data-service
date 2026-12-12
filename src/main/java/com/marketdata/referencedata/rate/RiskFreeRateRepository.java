package com.marketdata.referencedata.rate;

import com.marketdata.referencedata.common.ReferenceValidationStatus;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

/** Durable persistence for risk-free rate observations (Task 2.7). */
public interface RiskFreeRateRepository {

    /**
     * Idempotently persists {@code request}: a repeat import carrying identical observed
     * content for the same {@code (seriesId, observationDate)} is a no-op (returns the
     * existing row, assigns no new revision); genuinely different content for an
     * already-observed date is inserted as a new, higher revision. The original revision
     * remains untouched and queryable.
     */
    RiskFreeRateObservation upsertRevision(RiskFreeRateImportRequest request, ReferenceValidationStatus validationStatus);

    /**
     * Legacy series lookup by declared availability. Use {@link #findLatestApplicable}
     * to require actual retrieval, publication and valuation-date evidence.
     */
    Optional<RiskFreeRateObservation> findLatestAsOf(String seriesId, Instant asOfKnowledgeTimestamp);

    /** Latest applicable observation under independent valuation and knowledge boundaries. */
    Optional<RiskFreeRateObservation> findLatestApplicable(String seriesId, LocalDate valuationDate, Instant knownBy);

    /** Highest verified revision recorded and available by the cut for the exact observation date. */
    Optional<RiskFreeRateObservation> findObservationAsOf(String seriesId, LocalDate observationDate, Instant knownBy);

    /** Every revision recorded for {@code seriesId}, most recent first, bounded by {@code limit}. */
    List<RiskFreeRateObservation> findHistory(String seriesId, int limit);

    /** The highest revision number currently stored for {@code (seriesId, observationDate)}, or 0. */
    int findLatestRevision(String seriesId, LocalDate observationDate);
}
