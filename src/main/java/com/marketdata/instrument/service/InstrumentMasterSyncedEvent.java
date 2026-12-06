package com.marketdata.instrument.service;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;

import java.util.List;
import java.util.UUID;

/**
 * Published by {@link InstrumentMasterServiceImpl} every time the in-memory
 * {@code InstrumentResolver} cache is (re)loaded from an active instrument master
 * version -- on cold startup load, after a successful daily sync, and after an
 * explicit rollback.
 *
 * <p>R7 remediation: this is the hook that lets {@code KiteInstrumentMappingSyncService}
 * register every Kite-provided instrument/derivative with the canonical identity
 * layer ({@code CanonicalInstrumentMappingService}) without {@code instrument.service}
 * (the legacy Kite instrument-master module) needing any direct dependency on
 * {@code instrument.canonical} -- mirroring how {@link com.marketdata.instrument.canonical.MappingChangedEvent}
 * already decouples the canonical layer from the Rust sidecar package.
 */
public record InstrumentMasterSyncedEvent(
        UUID versionId,
        List<Instrument> instruments,
        List<DerivativeContract> derivatives
) {
}
