package com.marketdata.instrument.contractspec;

import com.marketdata.instrument.canonical.ProviderName;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Default no-op recorder: preserves existing behaviour wherever contract-spec history is not wired in. */
public class NoOpInstrumentContractSpecHistoryRecorder implements InstrumentContractSpecHistoryRecorder {

    @Override
    public void recordObservation(
            UUID canonicalInstrumentId, ProviderName provider, String providerInstrumentId,
            Integer lotSize, BigDecimal tickSize, ContractTradingStatus tradingStatus,
            String currency, Instant observedAt, String sourceLineage
    ) {
        // Intentionally no-op.
    }
}
