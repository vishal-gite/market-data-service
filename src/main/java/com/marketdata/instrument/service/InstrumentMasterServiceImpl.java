package com.marketdata.instrument.service;

import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.MasterSyncStatus;
import com.marketdata.instrument.model.MasterVersionRecord;
import com.marketdata.instrument.parser.InstrumentParser;
import com.marketdata.instrument.parser.InstrumentParser.ParsedMasterResult;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.instrument.validator.InstrumentValidator;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class InstrumentMasterServiceImpl implements InstrumentMasterService {

    private static final Logger log = LoggerFactory.getLogger(InstrumentMasterServiceImpl.class);

    private final InstrumentProvider provider;
    private final InstrumentParser parser;
    private final InstrumentValidator validator;
    private final InstrumentRepository repository;
    private final InstrumentResolver resolver;
    private final ApplicationEventPublisher eventPublisher;
    private boolean initializing;
    private InstrumentMasterSyncedEvent startupNotification;

    public InstrumentMasterServiceImpl(
            InstrumentProvider provider,
            InstrumentParser parser,
            InstrumentValidator validator,
            InstrumentRepository repository,
            InstrumentResolver resolver,
            ApplicationEventPublisher eventPublisher
    ) {
        this.provider = provider;
        this.parser = parser;
        this.validator = validator;
        this.repository = repository;
        this.resolver = resolver;
        this.eventPublisher = eventPublisher;
    }

    @PostConstruct
    @Override
    public synchronized void initializeCacheOnStartup() {
        initializing = true;
        try {
            loadInitialMaster();
        } finally {
            initializing = false;
        }
    }

    private void loadInitialMaster() {
        log.info("Checking for existing active Instrument Master version in database...");
        Optional<MasterVersionRecord> activeVersionOpt = repository.getActiveMasterVersion();

        if (activeVersionOpt.isPresent()) {
            MasterVersionRecord active = activeVersionOpt.get();
            log.info("Loading instruments from active version {} (Version Number: {})...",
                    active.versionId(), active.versionNumber());

            List<Instrument> instruments = repository.loadInstrumentsByVersion(active.versionId());
            List<DerivativeContract> derivatives = repository.loadDerivativesByVersion(active.versionId());

            resolver.reloadCache(instruments, derivatives);
            log.info("Startup Instrument Cache ready with {} active instruments.", instruments.size());
            notifyMasterSync(new InstrumentMasterSyncedEvent(active.versionId(), instruments, derivatives));
        } else {
            log.warn("No active Instrument Master version found in database! Triggering cold master sync...");
            syncMasterDaily();
        }
    }

    @Override
    public synchronized MasterVersionRecord syncMasterDaily() {
        UUID newVersionId = UUID.randomUUID();
        String sourceUrl = provider.getSourceUrl();
        log.info("STARTING INSTRUMENT MASTER SYNC: New Version ID = {}", newVersionId);

        MasterVersionRecord initialRecord = MasterVersionRecord.createInitial(newVersionId, sourceUrl);
        repository.createMasterVersion(initialRecord);

        long startDownloadTime = System.currentTimeMillis();
        ParsedMasterResult parsedResult;

        try {
            // 1. Stream Download and Parsing
            try (InputStream stream = provider.downloadInstrumentsStream()) {
                parsedResult = parser.parse(stream, newVersionId);
            }

            // 2. Strict Mathematical & Structural Invariants Validation
            validator.validateMasterOrThrow(parsedResult);

            // 3. Batch Persistence to TimescaleDB / Postgres
            log.info("Persisting parsed instruments into database for version: {}...", newVersionId);
            repository.saveInstrumentsBatch(parsedResult.instruments());
            repository.saveDerivativesBatch(parsedResult.derivatives());

            // 4. Update status in registry
            int eqCount = (int) parsedResult.instruments().stream().filter(i -> "EQ".equals(i.instrumentType().name())).count();
            repository.updateMasterVersionStatus(
                    newVersionId,
                    MasterSyncStatus.ACTIVE,
                    parsedResult.totalProcessedCount(),
                    eqCount,
                    parsedResult.derivatives().size()
            );

            // 5. Activate New Version in DB (Supercedes previous version)
            repository.activateMasterVersion(newVersionId);

            // 6. Hot-reload In-Memory Resolver Cache (Zero downtime)
            resolver.reloadCache(parsedResult.instruments(), parsedResult.derivatives());

            // 7. R7 remediation: notify canonical-identity sync listeners (e.g.
            // KiteInstrumentMappingSyncService) that a new instrument set is live.
            eventPublisher.publishEvent(new InstrumentMasterSyncedEvent(
                    newVersionId, parsedResult.instruments(), parsedResult.derivatives()));

            long totalDuration = System.currentTimeMillis() - startDownloadTime;
            log.info("INSTRUMENT MASTER SYNC COMPLETED SUCCESSFULLY in {}ms! Total Instruments: {}, Version: {}",
                    totalDuration, parsedResult.totalProcessedCount(), newVersionId);

            return repository.getActiveMasterVersion().orElseThrow();

        } catch (Exception e) {
            log.error("CRITICAL: Instrument Master Sync FAILED for version: {}", newVersionId, e);
            repository.updateMasterVersionStatus(newVersionId, MasterSyncStatus.FAILED, 0, 0, 0);
            throw new RuntimeException("Instrument Master synchronization failed: " + e.getMessage(), e);
        }
    }

    private void notifyMasterSync(InstrumentMasterSyncedEvent event) {
        if (initializing) {
            startupNotification = event;
        } else {
            eventPublisher.publishEvent(event);
        }
    }

    @EventListener(ContextRefreshedEvent.class)
    synchronized void publishStartupMaster() {
        // Annotation-based mapping listeners are registered after singleton initialization.
        var startup = startupNotification;
        startupNotification = null;
        if (startup != null) eventPublisher.publishEvent(startup);
    }

    @Override
    public Optional<MasterVersionRecord> getCurrentActiveVersion() {
        return repository.getActiveMasterVersion();
    }

    @Override
    public synchronized void rollbackToVersion(UUID versionId) {
        log.warn("INITIATING INSTRUMENT MASTER ROLLBACK to version: {}", versionId);
        List<Instrument> instruments = repository.loadInstrumentsByVersion(versionId);
        List<DerivativeContract> derivatives = repository.loadDerivativesByVersion(versionId);

        if (instruments.isEmpty()) {
            throw new IllegalArgumentException("Cannot rollback: Target version contains no persisted records: " + versionId);
        }

        repository.activateMasterVersion(versionId);
        resolver.reloadCache(instruments, derivatives);
        eventPublisher.publishEvent(new InstrumentMasterSyncedEvent(versionId, instruments, derivatives));
        log.info("Rollback complete. Active version is now: {}", versionId);
    }
}