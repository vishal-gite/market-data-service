package com.marketdata.instrument.contractspec;

import com.marketdata.instrument.canonical.ProviderName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Delegates to the durable repository, isolating sync-loop callers from persistence failures. */
@Component
public class InstrumentContractSpecHistoryRecorderImpl implements InstrumentContractSpecHistoryRecorder {

    private static final Logger log = LoggerFactory.getLogger(InstrumentContractSpecHistoryRecorderImpl.class);

    private final InstrumentContractSpecHistoryRepository repository;

    public InstrumentContractSpecHistoryRecorderImpl(InstrumentContractSpecHistoryRepository repository) {
        this.repository = repository;
    }

    @Override
    public void recordObservation(
            UUID canonicalInstrumentId, ProviderName provider, String providerInstrumentId,
            Integer lotSize, BigDecimal tickSize, ContractTradingStatus tradingStatus,
            String currency, Instant observedAt, String sourceLineage
    ) {
        try {
            repository.appendIfChanged(canonicalInstrumentId, provider, providerInstrumentId, lotSize, tickSize,
                    tradingStatus, currency, observedAt, sourceLineage);
        } catch (RuntimeException e) {
            // A contract-spec-history recording failure must never fail canonical instrument
            // registration itself; it is logged for operational visibility and retried
            // naturally on the next sync cycle.
            log.warn("Failed to record contract spec history for canonicalInstrumentId={} provider={}: {}",
                    canonicalInstrumentId, provider, e.getMessage(), e);
        }
    }
}
