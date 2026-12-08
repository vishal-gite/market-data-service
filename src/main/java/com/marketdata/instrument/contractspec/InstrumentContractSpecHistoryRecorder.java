package com.marketdata.instrument.contractspec;

import com.marketdata.instrument.canonical.ProviderName;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Narrow seam hooked into provider instrument-master sync (Task 2.8), analogous to
 * {@code InstrumentMasterSnapshotRecorder}. Recording failures must never fail the
 * canonical-instrument registration that triggered them.
 */
public interface InstrumentContractSpecHistoryRecorder {

    void recordObservation(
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
}
