package com.marketdata.instrument.angelone;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.provider.AngelOneInstrumentProvider;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.snapshot.InstrumentMasterSnapshotRecorder;
import com.marketdata.instrument.snapshot.NoOpInstrumentMasterSnapshotRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.http.HttpClient;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Registers every live-feed-addressable instrument in Angel One's public instrument master with
 * the canonical mapping service as {@code (ProviderName.ANGEL_ONE, compositeToken)}, where the
 * composite token is {@code (exchangeType << 32) | token} - identical to the instrument token
 * emitted by the Rust {@code angel-decoder} crate, so decoded ticks resolve through the same
 * mapping. Mirrors {@code DhanInstrumentMappingSyncService}.
 *
 * <p>No instrument identity is fabricated here: all canonical ids are derived by
 * {@link CanonicalInstrumentMappingService#registerMapping}. Structurally invalid rows (e.g.
 * index rows with a zero tick size) are persisted by that service as {@code INVALID} for audit
 * and never resolve.</p>
 */
@Component
public class AngelOneInstrumentMappingSyncService {

    private static final Logger log = LoggerFactory.getLogger(AngelOneInstrumentMappingSyncService.class);

    public record SyncSummary(int rows, int registered, int invalid, int failed,
                              int skippedUnsupported, int skippedMalformed) {
    }

    private final CanonicalInstrumentMappingService mappingService;
    private final ApplicationProperties properties;
    private final InstrumentProvider instrumentProvider;
    private final InstrumentMasterSnapshotRecorder snapshotRecorder;
    private final AtomicBoolean syncInProgress = new AtomicBoolean(false);

    @Autowired
    public AngelOneInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                                ApplicationProperties properties,
                                                @Qualifier("wsHttpClient") HttpClient httpClient,
                                                InstrumentMasterSnapshotRecorder snapshotRecorder) {
        this(mappingService, properties,
                new AngelOneInstrumentProvider(properties.provider().angelOne().instrumentsUrl(), httpClient),
                snapshotRecorder);
    }

    AngelOneInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                         ApplicationProperties properties,
                                         InstrumentProvider instrumentProvider) {
        this(mappingService, properties, instrumentProvider, NoOpInstrumentMasterSnapshotRecorder.INSTANCE);
    }

    /**
     * Phase 4 Batch 4.1: overload adding provider instrument-master snapshot archival,
     * independent of canonical-mapping registration outcomes. The package-private 3-arg
     * constructor above is preserved unchanged (delegating to a no-op recorder) so existing
     * tests that call it directly are unaffected.
     */
    AngelOneInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                         ApplicationProperties properties,
                                         InstrumentProvider instrumentProvider,
                                         InstrumentMasterSnapshotRecorder snapshotRecorder) {
        this.mappingService = mappingService;
        this.properties = properties;
        this.instrumentProvider = instrumentProvider;
        this.snapshotRecorder = snapshotRecorder;
    }

    /** Syncs asynchronously after startup, only when the Angel One live feed is enabled. */
    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        if (!properties.provider().angelOne().liveFeedEnabled()) {
            log.debug("Angel One live feed disabled; skipping Angel One instrument master mapping sync");
            return;
        }
        Thread.ofVirtual().name("angel-one-scrip-master-sync").start(() -> {
            try {
                sync();
            } catch (RuntimeException e) {
                log.error("Angel One instrument master mapping sync failed", e);
            }
        });
    }

    /** Downloads the instrument master and registers mappings. Returns null if a sync is already running. */
    public SyncSummary sync() {
        if (!syncInProgress.compareAndSet(false, true)) {
            log.warn("Angel One instrument master mapping sync already in progress; ignoring request");
            return null;
        }
        try (InputStream in = instrumentProvider.downloadInstrumentsStream()) {
            return syncFrom(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed closing Angel One instrument master stream", e);
        } finally {
            syncInProgress.set(false);
        }
    }

    public SyncSummary syncFrom(InputStream instrumentMaster) {
        AtomicInteger registered = new AtomicInteger();
        AtomicInteger invalid = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        AtomicInteger snapshotted = new AtomicInteger();
        // Snapshot archival is strictly best-effort and secondary to canonical-mapping
        // registration: nothing here is allowed to influence the registration outcome or
        // abort parsing, even if the recorder implementation misbehaves.
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession snapshotSession =
                beginSnapshotSafely(ProviderName.ANGEL_ONE);
        AngelOneScripMasterParser.Stats stats = AngelOneScripMasterParser.parse(instrumentMaster, entry -> {
            String providerInstrumentId = String.valueOf(entry.key().compositeToken());
            try {
                MappingRegistrationResult result = mappingService.registerMapping(new MappingRegistrationRequest(
                        ProviderName.ANGEL_ONE,
                        providerInstrumentId,
                        entry.attributes(),
                        MappingSource.INSTRUMENT_MASTER_SYNC));
                if (result.mapping().validationStatus() == ValidationStatus.VALID) {
                    registered.incrementAndGet();
                } else {
                    invalid.incrementAndGet();
                }
            } catch (RuntimeException e) {
                if (failed.incrementAndGet() <= 10) {
                    log.warn("Failed registering Angel One mapping for {}: {}", entry.key(), e.getMessage());
                }
            }
            recordSnapshotEntrySafely(snapshotSession, providerInstrumentId, entry.attributes());
            snapshotted.incrementAndGet();
        });
        completeSnapshotSafely(snapshotSession, snapshotted.get());
        SyncSummary summary = new SyncSummary(stats.rows(), registered.get(), invalid.get(), failed.get(),
                stats.skippedUnsupported(), stats.skippedMalformed());
        log.info("Angel One instrument master mapping sync from {} complete: {}",
                instrumentProvider.getSourceUrl(), summary);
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
                                            String providerInstrumentId, com.marketdata.instrument.canonical.CanonicalInstrumentAttributes attributes) {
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
}
