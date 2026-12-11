package com.marketdata.instrument.contractspec;

import com.marketdata.instrument.canonical.ProviderName;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Durable effective-dated contract specification history (Task 2.8). */
public interface InstrumentContractSpecHistoryRepository {

    /**
     * Appends a new version only if at least one tracked attribute differs from the
     * currently-open version for {@code (canonicalInstrumentId, provider)}; an identical
     * repeated observation is a no-op (required behaviour #3). An {@code observedAt} at or
     * before the currently-open version's {@code effectiveFrom} is rejected as a stale/
     * out-of-order observation rather than corrupting history (required behaviour #8).
     */
    void appendIfChanged(
            UUID canonicalInstrumentId,
            ProviderName provider,
            String providerInstrumentId,
            Integer lotSize,
            BigDecimal tickSize,
            ContractTradingStatus tradingStatus,
            String currency,
            Instant observedAt,
            String sourceLineage
    );

    /**
     * The version in effect as of {@code asOf} for {@code (canonicalInstrumentId, provider)},
     * or empty if {@code asOf} predates the first archived snapshot -- never fabricated from
     * the current instrument master (required behaviour #7).
     */
    Optional<InstrumentContractSpecVersion> resolveAsOf(UUID canonicalInstrumentId, ProviderName provider, Instant asOf);

    List<InstrumentContractSpecVersion> resolveObservedBatch(List<UUID> canonicalIds, ProviderName provider, Instant asOf);

    /** Full version history, most recent first. */
    List<InstrumentContractSpecVersion> history(UUID canonicalInstrumentId, ProviderName provider);
}
