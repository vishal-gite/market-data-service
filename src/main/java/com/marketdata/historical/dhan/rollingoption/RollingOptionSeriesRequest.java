package com.marketdata.historical.dhan.rollingoption;

import com.marketdata.instrument.model.OptionType;

import java.time.Instant;

/**
 * One historical request for a Dhan ATM-relative rolling-option series: "the {@code atmOffset}
 * strike away from ATM, in the {@code expirySeries} bucket, for {@code optionType}, on
 * {@code underlyingSecurityId}". Never an exact-contract/fixed-strike request (mandate section
 * 10's "critical identity constraint").
 *
 * @param atmOffset number of strike steps away from the at-the-money strike on each observation
 *                  date (0 = ATM, positive = further out-of-the-money for calls, negative = ITM
 *                  for calls; sign convention is provider-defined and preserved as supplied, not
 *                  reinterpreted by this client)
 */
public record RollingOptionSeriesRequest(
        String underlyingSecurityId,
        String exchangeSegment,
        RollingOptionExpirySeries expirySeries,
        int atmOffset,
        OptionType optionType,
        Instant from,
        Instant to,
        String intervalCode
) {
    public RollingOptionSeriesRequest {
        if (underlyingSecurityId == null || underlyingSecurityId.isBlank()) {
            throw new IllegalArgumentException("underlyingSecurityId is required");
        }
        if (exchangeSegment == null || exchangeSegment.isBlank()) {
            throw new IllegalArgumentException("exchangeSegment is required");
        }
        if (expirySeries == null) {
            throw new IllegalArgumentException("expirySeries is required");
        }
        if (optionType == null) {
            throw new IllegalArgumentException("optionType is required");
        }
        if (from == null || to == null || !to.isAfter(from)) {
            throw new IllegalArgumentException("a valid [from, to) range is required");
        }
    }
}
