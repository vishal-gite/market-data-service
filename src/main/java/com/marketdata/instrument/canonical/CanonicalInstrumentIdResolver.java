package com.marketdata.instrument.canonical;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.time.Instant;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Read-optimized, in-memory (provider, providerInstrumentId) -> canonicalInstrumentId
 * cache for the Java publish hot path (Phase 3 mandate: Kafka partitioning must use
 * the canonical instrument id, never a temporary provider token, and lookups must
 * never make a per-tick DB/REST call).
 *
 * <p>Mirrors the existing Rust {@code InMemoryInstrumentMapper} pattern and the
 * established {@link RuntimeException} never-escape discipline of
 * {@code com.marketdata.rustsidecar.mapping.RustMappingSyncService}: the cache is
 * populated with an initial full snapshot at startup ({@link #loadInitialSnapshot()})
 * and kept current via {@link MappingChangedEvent} without ever issuing a blocking
 * repository call from a publisher thread.
 *
 * <p>A cache miss (unmapped provider token, not-yet-synced new instrument, or startup
 * race before {@link #loadInitialSnapshot()} completes) resolves to {@link Optional#empty()}.
 * Per the Phase 3 decision, callers fall back to token-based partitioning on a miss
 * rather than quarantining -- see {@code PartitionKeyResolver}.
 */
@Component
public class CanonicalInstrumentIdResolver {

    private static final Logger log = LoggerFactory.getLogger(CanonicalInstrumentIdResolver.class);

    private final CanonicalInstrumentMappingService mappingService;
    private final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();
    private final AtomicLong loadedSnapshotVersion = new AtomicLong(-1);

    public CanonicalInstrumentIdResolver(CanonicalInstrumentMappingService mappingService) {
        this.mappingService = mappingService;
    }

    @PostConstruct
    void loadInitialSnapshot() {
        try {
            MappingSnapshot snapshot = mappingService.buildFullSnapshot();
            for (MappingSnapshotEntry entry : snapshot.entries()) {
                applyEntry(entry.provider(), entry.providerInstrumentId(), entry.canonicalInstrumentId(), entry.status());
            }
            loadedSnapshotVersion.set(snapshot.version());
            log.info("canonical-id-resolver: loaded initial snapshot version={} with {} resolvable entries",
                    snapshot.version(), cache.size());
        } catch (Exception e) {
            // Never fail service startup because the mapping store is unreachable -- the
            // resolver simply stays empty (every lookup misses, publishers fall back to
            // token-based partitioning + a logged/metered warning) until a later
            // MappingChangedEvent or restart succeeds.
            log.error("canonical-id-resolver: failed to load initial mapping snapshot -- "
                    + "resolver will serve no mappings until a MappingChangedEvent arrives or the service restarts", e);
        }
    }

    /**
     * C1/C2 fix: {@code registerMapping()} is now wrapped in a single database
     * transaction (see {@code CanonicalInstrumentMappingServiceImpl}). Reacting to
     * {@link MappingChangedEvent} before that transaction commits would let this
     * cache (and the Rust sidecar sync, via the sibling listener in
     * {@code RustMappingSyncService}) observe a mapping that a subsequent step in
     * the same transaction could still roll back. {@code AFTER_COMMIT} defers the
     * cache update until the mutation is durable; {@code fallbackExecution = true}
     * preserves the previous synchronous behavior for any caller with no active
     * Spring transaction (e.g. direct unit-test invocation).
     */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void onMappingChanged(MappingChangedEvent event) {
        ProviderInstrumentMapping mapping = event.result().mapping();
        MappingEntryStatus status = mapping.isResolvableAt(Instant.now())
                ? MappingEntryStatus.ACTIVE
                : MappingEntryStatus.REVOKED;
        String canonicalId = mapping.canonicalInstrumentId() == null ? null : mapping.canonicalInstrumentId().toString();
        applyEntry(mapping.provider(), mapping.providerInstrumentId(), canonicalId, status);
    }

    /** Resolves the canonical instrument id for a numeric provider token, or empty on a cache miss. */
    public Optional<String> resolve(ProviderName provider, long providerInstrumentToken) {
        return resolve(provider, String.valueOf(providerInstrumentToken));
    }

    public Optional<String> resolve(ProviderName provider, String providerInstrumentId) {
        return Optional.ofNullable(cache.get(key(provider, providerInstrumentId)));
    }

    /** Number of currently-resolvable entries held in the cache (test/diagnostic use). */
    public int size() {
        return cache.size();
    }

    private void applyEntry(ProviderName provider, String providerInstrumentId, String canonicalInstrumentId, MappingEntryStatus status) {
        String k = key(provider, providerInstrumentId);
        if (status == MappingEntryStatus.ACTIVE && canonicalInstrumentId != null) {
            cache.put(k, canonicalInstrumentId);
        } else {
            cache.remove(k);
        }
    }

    private static String key(ProviderName provider, String providerInstrumentId) {
        return provider.name().toLowerCase(Locale.ROOT) + ':' + providerInstrumentId;
    }
}
