package com.marketdata.instrument.contractspec;

import com.marketdata.instrument.canonical.ProviderName;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

/**
 * One effective-dated version of a contract's lot size / tick size / trading status
 * (Task 2.8). {@code effectiveFrom} is the instant Service 1 first observed this
 * specification to be in effect (via a provider instrument-master sync), NOT a confirmed
 * official change-effective date unless {@code sourcePublicationAt} is also present --
 * callers must not conflate the two.
 */
public record InstrumentContractSpecVersion(
        UUID canonicalInstrumentId,
        ProviderName provider,
        String providerInstrumentId,
        Integer lotSize,
        BigDecimal tickSize,
        BigDecimal contractMultiplier,
        ContractTradingStatus tradingStatus,
        LocalDate listingDate,
        LocalDate delistingDate,
        String currency,
        Instant effectiveFrom,
        Instant effectiveTo,
        Instant sourceObservedAt,
        Instant sourcePublicationAt,
        String sourceLineage,
        int recordVersion
) {
    public InstrumentContractSpecVersion {
        Objects.requireNonNull(canonicalInstrumentId, "canonicalInstrumentId cannot be null");
        Objects.requireNonNull(provider, "provider cannot be null");
        Objects.requireNonNull(providerInstrumentId, "providerInstrumentId cannot be null");
        Objects.requireNonNull(tradingStatus, "tradingStatus cannot be null");
        Objects.requireNonNull(currency, "currency cannot be null");
        Objects.requireNonNull(effectiveFrom, "effectiveFrom cannot be null");
        Objects.requireNonNull(sourceObservedAt, "sourceObservedAt cannot be null");
        Objects.requireNonNull(sourceLineage, "sourceLineage cannot be null");
    }

    /** Whether this version is the current, still-open specification (no successor yet). */
    public boolean isCurrent() {
        return effectiveTo == null;
    }
}
