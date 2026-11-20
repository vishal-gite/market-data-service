package com.marketdata.instrument.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.provider.DhanInstrumentProvider;
import com.marketdata.instrument.provider.InstrumentProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
 * Registers every live-feed-addressable instrument in Dhan's scrip master with the canonical
 * mapping service as {@code (ProviderName.DHAN, compositeToken)}, where the composite token is
 * {@code (ExchangeSegment code << 32) | SecurityId} - identical to the instrument token emitted
 * by the Rust {@code dhan-decoder} crate, so decoded ticks resolve through the same mapping.
 *
 * <p>No instrument identity is fabricated here: all canonical ids are derived by
 * {@link CanonicalInstrumentMappingService#registerMapping}. Structurally invalid rows are
 * persisted by that service as {@code INVALID} for audit and never resolve.</p>
 */
@Component
public class DhanInstrumentMappingSyncService {

    private static final Logger log = LoggerFactory.getLogger(DhanInstrumentMappingSyncService.class);

    public record SyncSummary(int rows, int registered, int invalid, int failed,
                              int skippedUnsupported, int skippedMalformed) {
    }

    private final CanonicalInstrumentMappingService mappingService;
    private final ApplicationProperties properties;
    private final InstrumentProvider instrumentProvider;
    private final AtomicBoolean syncInProgress = new AtomicBoolean(false);

    // Same startup-crash fix as DhanWebSocketConnectionManager: two constructors with
    // neither annotated causes Spring to fall back to no-arg instantiation. Mirrors the
    // sibling AngelOneInstrumentMappingSyncService, which already has this annotation.
    @org.springframework.beans.factory.annotation.Autowired
    public DhanInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                            ApplicationProperties properties,
                                            @Qualifier("wsHttpClient") HttpClient httpClient) {
        this(mappingService, properties,
                new DhanInstrumentProvider(properties.provider().dhan().instrumentsUrl(), httpClient));
    }

    DhanInstrumentMappingSyncService(CanonicalInstrumentMappingService mappingService,
                                     ApplicationProperties properties,
                                     InstrumentProvider instrumentProvider) {
        this.mappingService = mappingService;
        this.properties = properties;
        this.instrumentProvider = instrumentProvider;
    }

    /** Syncs asynchronously after startup, only when the Dhan live feed is enabled. */
    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        if (!properties.provider().dhan().liveFeedEnabled()) {
            log.debug("Dhan live feed disabled; skipping Dhan scrip master mapping sync");
            return;
        }
        Thread.ofVirtual().name("dhan-scrip-master-sync").start(() -> {
            try {
                sync();
            } catch (RuntimeException e) {
                log.error("Dhan scrip master mapping sync failed", e);
            }
        });
    }

    /** Downloads the scrip master and registers mappings. Returns null if a sync is already running. */
    public SyncSummary sync() {
        if (!syncInProgress.compareAndSet(false, true)) {
            log.warn("Dhan scrip master mapping sync already in progress; ignoring request");
            return null;
        }
        try (InputStream in = instrumentProvider.downloadInstrumentsStream()) {
            return syncFrom(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed closing Dhan scrip master stream", e);
        } finally {
            syncInProgress.set(false);
        }
    }

    public SyncSummary syncFrom(InputStream scripMaster) {
        AtomicInteger registered = new AtomicInteger();
        AtomicInteger invalid = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        DhanScripMasterParser.Stats stats = DhanScripMasterParser.parse(scripMaster, entry -> {
            try {
                MappingRegistrationResult result = mappingService.registerMapping(new MappingRegistrationRequest(
                        ProviderName.DHAN,
                        String.valueOf(entry.key().compositeToken()),
                        entry.attributes(),
                        MappingSource.INSTRUMENT_MASTER_SYNC));
                if (result.mapping().validationStatus() == ValidationStatus.VALID) {
                    registered.incrementAndGet();
                } else {
                    invalid.incrementAndGet();
                }
            } catch (RuntimeException e) {
                if (failed.incrementAndGet() <= 10) {
                    log.warn("Failed registering Dhan mapping for {}: {}", entry.key(), e.getMessage());
                }
            }
        });
        SyncSummary summary = new SyncSummary(stats.rows(), registered.get(), invalid.get(), failed.get(),
                stats.skippedUnsupported(), stats.skippedMalformed());
        log.info("Dhan scrip master mapping sync from {} complete: {}", instrumentProvider.getSourceUrl(), summary);
        return summary;
    }
}
