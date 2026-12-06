package com.marketdata.instrument.kite;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.service.InstrumentMasterSyncedEvent;
import com.marketdata.instrument.snapshot.InstrumentMasterSnapshotRecorder;
import com.marketdata.instrument.snapshot.NoOpInstrumentMasterSnapshotRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * R7 remediation: registers every Kite-provided instrument and derivative contract
 * with the canonical mapping service as {@code (ProviderName.KITE, instrumentToken)},
 * mirroring {@code DhanInstrumentMappingSyncService} and
 * {@code AngelOneInstrumentMappingSyncService} -- both of which already existed, but had
 * no Kite equivalent (Pre-Phase-3 audit finding R7: "Canonical cross-broker instrument
 * mapping is incompletely wired for Kite, the platform's primary provider").
 *
 * <p>Triggered by {@link InstrumentMasterSyncedEvent}, published by
 * {@code InstrumentMasterServiceImpl} on cold-startup cache load, every successful daily
 * master sync, and explicit rollback -- i.e. exactly the occasions the legacy Kite
 * instrument-master module itself considers its active instrument set to have changed.
 *
 * <p>No instrument identity is fabricated here: all canonical ids are derived by
 * {@link CanonicalInstrumentMappingService#registerMapping}. Structurally invalid rows
 * (e.g. index rows with a zero lot size) are persisted by that service as {@code INVALID}
 * for audit and never resolve -- identical behavior to the Dhan/Angel One sync services.
 *
 * <p>A token present in both the {@code instruments} and {@code derivatives} lists (every
 * {@link DerivativeContract} row's underlying {@link Instrument} row is also carried in
 * {@code instruments} by {@code StreamingCsvInstrumentParser}) is registered exactly once,
 * using the richer derivative attributes -- registering it twice would needlessly create a
 * second mapping version superseding the first on every sync.
 */
@Component
public class KiteInstrumentMappingSyncService {

    private static final Logger log = LoggerFactory.getLogger(KiteInstrumentMappingSyncService.class);

    public record SyncSummary(int instruments, int derivatives, int registered, int invalid, int failed) {
    }

    private final CanonicalInstrumentMappingService mappingService;
    private final InstrumentMasterSnapshotRecorder snapshotRecorder;
    private final AtomicBoolean syncInProgress = new AtomicBoolean(false);

    public KiteInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService) {
        this(mappingService, NoOpInstrumentMasterSnapshotRecorder.INSTANCE);
    }

    /**
     * Phase 4 Batch 4.1: overload adding provider instrument-master snapshot archival,
     * independent of canonical-mapping registration outcomes. The single-arg constructor
     * above is preserved unchanged (delegating to a no-op recorder) so existing callers and
     * tests are unaffected.
     */
    public KiteInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                             InstrumentMasterSnapshotRecorder snapshotRecorder) {
        this.mappingService = mappingService;
        this.snapshotRecorder = snapshotRecorder;
    }

    @EventListener
    public void onInstrumentMasterSynced(InstrumentMasterSyncedEvent event) {
        Thread.ofVirtual().name("kite-instrument-mapping-sync").start(() -> {
            try {
                sync(event.instruments(), event.derivatives());
            } catch (RuntimeException e) {
                log.error("Kite instrument mapping sync failed for version {}", event.versionId(), e);
            }
        });
    }

    /** Registers mappings for the given instrument set. Returns null if a sync is already running. */
    public SyncSummary sync(List<Instrument> instruments, List<DerivativeContract> derivatives) {
        if (!syncInProgress.compareAndSet(false, true)) {
            log.warn("Kite instrument mapping sync already in progress; ignoring request");
            return null;
        }
        try {
            return syncFrom(instruments, derivatives);
        } finally {
            syncInProgress.set(false);
        }
    }

    SyncSummary syncFrom(List<Instrument> instruments, List<DerivativeContract> derivatives) {
        AtomicInteger registered = new AtomicInteger();
        AtomicInteger invalid = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        AtomicInteger snapshotted = new AtomicInteger();

        // Snapshot archival is strictly best-effort and secondary to canonical-mapping
        // registration: nothing in this block is allowed to influence the registration
        // outcome or abort the loop below, even if the recorder implementation misbehaves.
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession snapshotSession =
                beginSnapshotSafely(ProviderName.KITE);

        Set<Long> derivativeTokens = new HashSet<>();
        for (DerivativeContract contract : derivatives) {
            derivativeTokens.add(contract.instrumentToken());
            String providerInstrumentId = String.valueOf(contract.instrumentToken());
            CanonicalInstrumentAttributes attributes = toAttributes(contract);
            registerOne(providerInstrumentId, attributes, registered, invalid, failed);
            recordSnapshotEntrySafely(snapshotSession, providerInstrumentId, attributes);
            snapshotted.incrementAndGet();
        }
        for (Instrument instrument : instruments) {
            if (derivativeTokens.contains(instrument.instrumentToken())) {
                continue;
            }
            String providerInstrumentId = String.valueOf(instrument.instrumentToken());
            CanonicalInstrumentAttributes attributes = toAttributes(instrument);
            registerOne(providerInstrumentId, attributes, registered, invalid, failed);
            recordSnapshotEntrySafely(snapshotSession, providerInstrumentId, attributes);
            snapshotted.incrementAndGet();
        }
        completeSnapshotSafely(snapshotSession, snapshotted.get());

        SyncSummary summary = new SyncSummary(instruments.size(), derivatives.size(), registered.get(), invalid.get(), failed.get());
        log.info("Kite instrument mapping sync complete: {}", summary);
        return summary;
    }

    private InstrumentMasterSnapshotRecorder.SnapshotRecordingSession beginSnapshotSafely(ProviderName provider) {
        try {
            return snapshotRecorder.beginSnapshot(provider);
        } catch (RuntimeException e) {
            log.warn("Instrument master snapshot recorder failed to start a run for {}; continuing without snapshot archival", provider, e);
            return NoOpInstrumentMasterSnapshotRecorder.INSTANCE.beginSnapshot(provider);
        }
    }

    private void recordSnapshotEntrySafely(InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session,
                                            String providerInstrumentId, CanonicalInstrumentAttributes attributes) {
        try {
            session.record(providerInstrumentId, attributes);
        } catch (RuntimeException e) {
            log.warn("Instrument master snapshot recorder failed to record entry {}", providerInstrumentId, e);
        }
    }

    private void completeSnapshotSafely(InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session, int totalParsed) {
        try {
            session.complete(totalParsed);
        } catch (RuntimeException e) {
            log.warn("Instrument master snapshot recorder failed to finalize run", e);
        }
    }

    private void registerOne(String providerInstrumentId, CanonicalInstrumentAttributes attributes,
                              AtomicInteger registered, AtomicInteger invalid, AtomicInteger failed) {
        try {
            MappingRegistrationResult result = mappingService.registerMapping(new MappingRegistrationRequest(
                    ProviderName.KITE, providerInstrumentId, attributes, MappingSource.INSTRUMENT_MASTER_SYNC));
            if (result.mapping().validationStatus() == ValidationStatus.VALID) {
                registered.incrementAndGet();
            } else {
                invalid.incrementAndGet();
            }
        } catch (RuntimeException e) {
            if (failed.incrementAndGet() <= 10) {
                log.warn("Failed registering Kite mapping for token {}: {}", providerInstrumentId, e.getMessage());
            }
        }
    }

    private static CanonicalInstrumentAttributes toAttributes(Instrument instrument) {
        InstrumentClass instrumentClass = instrument.instrumentType() == InstrumentType.INDEX
                ? InstrumentClass.INDEX
                : InstrumentClass.EQUITY;
        String underlying = instrument.name().isBlank() ? instrument.tradingSymbol() : instrument.name();
        return new CanonicalInstrumentAttributes(
                instrumentClass,
                underlying,
                null,
                null,
                null,
                instrument.exchange(),
                instrument.segment(),
                instrument.lotSize(),
                instrument.tickSize(),
                instrument.tradingSymbol(),
                null,
                null
        );
    }

    private static CanonicalInstrumentAttributes toAttributes(DerivativeContract contract) {
        InstrumentClass instrumentClass = contract.isOption() ? InstrumentClass.OPTION : InstrumentClass.FUTURE;
        String segment = deriveSegment(contract.exchange(), contract.isOption());
        return new CanonicalInstrumentAttributes(
                instrumentClass,
                contract.underlying(),
                contract.expiryDate(),
                contract.strikePrice(),
                contract.optionType(),
                contract.exchange(),
                segment,
                contract.lotSize(),
                contract.tickSize(),
                contract.tradingSymbol(),
                null,
                contract.expiryDate()
        );
    }

    /**
     * {@link DerivativeContract} does not retain the original CSV segment column (e.g.
     * {@code NFO-OPT}/{@code NFO-FUT}), only {@code exchange} and {@code contractType} --
     * so the exchange-prefixed segment is reconstructed the same way
     * {@code StreamingCsvInstrumentParser#isDerivativeSegment} recognizes it on the way in.
     */
    private static String deriveSegment(String exchange, boolean isOption) {
        String suffix = isOption ? "-OPT" : "-FUT";
        if (exchange == null || exchange.isBlank()) {
            return "UNKNOWN" + suffix;
        }
        return exchange.trim().toUpperCase(java.util.Locale.ROOT) + suffix;
    }
}
