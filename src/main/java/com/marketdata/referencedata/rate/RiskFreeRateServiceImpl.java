package com.marketdata.referencedata.rate;

import com.marketdata.referencedata.common.ReferenceValidationStatus;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Set;

@Service
public class RiskFreeRateServiceImpl implements RiskFreeRateService {

    /**
     * The only units Service 1 currently trusts enough to mark VALID. An unrecognized unit is
     * not rejected outright (the source record is still preserved for audit) but is marked
     * INVALID so it can never silently feed a point-in-time lookup.
     */
    private static final Set<String> KNOWN_RATE_UNITS = Set.of("PERCENT_PER_ANNUM", "BASIS_POINTS");

    private final RiskFreeRateRepository repository;

    public RiskFreeRateServiceImpl(RiskFreeRateRepository repository) {
        this.repository = repository;
    }

    @Override
    public RiskFreeRateObservation importObservation(RiskFreeRateImportRequest request) {
        ReferenceValidationStatus status = isStructurallyValid(request)
                ? ReferenceValidationStatus.VALID
                : ReferenceValidationStatus.INVALID;
        return repository.upsertRevision(request, status);
    }

    private static boolean isStructurallyValid(RiskFreeRateImportRequest request) {
        if (!KNOWN_RATE_UNITS.contains(request.rateUnits())) {
            return false;
        }
        if (request.observedRate() == null || request.observedRate().signum() < 0) {
            return false;
        }
        // A rate above 100% p.a. is not plausible for any of the currently supported
        // categories and almost certainly indicates a unit/parsing error upstream.
        return request.observedRate().doubleValue() <= 100.0;
    }

    @Override
    public RiskFreeRateLookupResult resolveAsOf(String seriesId, Instant asOfKnowledgeTimestamp, Duration maxAge) {
        return repository.findLatestAsOf(seriesId, asOfKnowledgeTimestamp)
                .map(observation -> RiskFreeRateLookupResult.of(observation, asOfKnowledgeTimestamp, maxAge))
                .orElseGet(RiskFreeRateLookupResult::unavailable);
    }
    @Override
    public RiskFreeRateLookupResult resolveLatestApplicable(String seriesId, LocalDate valuationDate,
                                                           Instant knownBy, Duration maxAge) {
        return repository.findLatestApplicable(seriesId, valuationDate, knownBy)
                .map(observation -> RiskFreeRateLookupResult.of(observation, knownBy, maxAge))
                .orElseGet(RiskFreeRateLookupResult::unavailable);
    }

    @Override
    public RiskFreeRateLookupResult resolveObservationAsOf(String seriesId, LocalDate observationDate,
                                                           Instant knownBy, Duration maxAge) {
        return repository.findObservationAsOf(seriesId, observationDate, knownBy)
                .map(observation -> RiskFreeRateLookupResult.of(observation, knownBy, maxAge))
                .orElseGet(RiskFreeRateLookupResult::unavailable);
    }
}
