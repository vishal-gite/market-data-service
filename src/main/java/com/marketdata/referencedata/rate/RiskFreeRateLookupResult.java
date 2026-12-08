package com.marketdata.referencedata.rate;

import com.marketdata.referencedata.common.ReferenceAvailabilityStatus;

import java.time.Instant;
import java.util.Optional;

/** Point-in-time lookup result: distinguishes "known and fresh" from "known but stale" from "unknown". */
public record RiskFreeRateLookupResult(
        Optional<RiskFreeRateObservation> observation,
        ReferenceAvailabilityStatus availabilityStatus
) {
    public static RiskFreeRateLookupResult unavailable() {
        return new RiskFreeRateLookupResult(Optional.empty(), ReferenceAvailabilityStatus.UNAVAILABLE);
    }

    public static RiskFreeRateLookupResult of(RiskFreeRateObservation observation, Instant asOf, java.time.Duration maxAge) {
        boolean stale = maxAge != null
                && java.time.Duration.between(observation.availabilityTimestamp(), asOf).compareTo(maxAge) > 0;
        return new RiskFreeRateLookupResult(Optional.of(observation),
                stale ? ReferenceAvailabilityStatus.STALE : ReferenceAvailabilityStatus.AVAILABLE);
    }
}
