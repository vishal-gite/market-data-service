package com.marketdata.instrument.canonical;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe, in-memory test double for {@link CanonicalInstrumentRepository}
 * and {@link ProviderInstrumentMappingRepository}, standing in for the real
 * Postgres-backed {@code Jdbc*} implementations so the service layer's
 * business logic can be unit-tested without Testcontainers/Docker (which Phase
 * 0 found unreliable in this environment).
 */
final class FakeMappingRepositories {

    private FakeMappingRepositories() {
    }

    static final class CanonicalInstruments implements CanonicalInstrumentRepository {
        private final Map<UUID, CanonicalInstrument> store = new ConcurrentHashMap<>();

        @Override
        public boolean upsertIfAbsent(CanonicalInstrument instrument) {
            CanonicalInstrument previous = store.putIfAbsent(instrument.canonicalInstrumentId(), instrument);
            if (previous == null) {
                return true;
            }
            // R21: mirror the real JdbcCanonicalInstrumentRepository's refresh-on-reregistration
            // behavior so unit tests against the service layer exercise the same contract.
            store.put(instrument.canonicalInstrumentId(), new CanonicalInstrument(
                    previous.canonicalInstrumentId(),
                    previous.instrumentClass(),
                    previous.underlying(),
                    previous.expiryDate(),
                    previous.strikePrice(),
                    previous.optionType(),
                    previous.exchange(),
                    previous.segment(),
                    instrument.lotSize(),
                    instrument.tickSize(),
                    instrument.tradingSymbol(),
                    instrument.status(),
                    previous.contractValidFrom(),
                    instrument.contractValidTo(),
                    previous.createdAt(),
                    instrument.updatedAt()
            ));
            return false;
        }

        @Override
        public Optional<CanonicalInstrument> findById(UUID canonicalInstrumentId) {
            return Optional.ofNullable(store.get(canonicalInstrumentId));
        }

        @Override
        public List<CanonicalInstrument> findAll() {
            return new ArrayList<>(store.values());
        }
    }

    static final class ProviderMappings implements ProviderInstrumentMappingRepository {
        private final Map<Long, ProviderInstrumentMapping> rows = new ConcurrentHashMap<>();
        private final AtomicLong idSeq = new AtomicLong(0);
        private final List<MappingSyncLogRow> syncLog = new ArrayList<>();
        private final AtomicLong syncVersionSeq = new AtomicLong(0);
        private final Object syncLogLock = new Object();

        private static String key(ProviderName provider, String providerInstrumentId) {
            return provider.name() + "|" + providerInstrumentId;
        }

        @Override
        public Optional<ProviderInstrumentMapping> findActiveMapping(ProviderName provider, String providerInstrumentId) {
            String k = key(provider, providerInstrumentId);
            return rows.values().stream()
                    .filter(m -> m.effectiveTo() == null && key(m.provider(), m.providerInstrumentId()).equals(k))
                    .findFirst();
        }

        @Override
        public List<ProviderInstrumentMapping> findMappingHistory(ProviderName provider, String providerInstrumentId) {
            String k = key(provider, providerInstrumentId);
            return rows.values().stream()
                    .filter(m -> key(m.provider(), m.providerInstrumentId()).equals(k))
                    .sorted((a, b) -> Long.compare(a.mappingVersion(), b.mappingVersion()))
                    .toList();
        }

        @Override
        public List<ProviderInstrumentMapping> findAllActive() {
            return rows.values().stream().filter(m -> m.effectiveTo() == null).toList();
        }

        @Override
        public void closeMapping(long mappingId, Instant effectiveTo, MappingStatus newStatus) {
            rows.computeIfPresent(mappingId, (id, m) -> new ProviderInstrumentMapping(
                    m.id(), m.provider(), m.providerInstrumentId(), m.canonicalInstrumentId(),
                    m.exchange(), m.segment(), m.mappingVersion(), m.effectiveFrom(), effectiveTo,
                    m.mappingSource(), newStatus, m.validationStatus(), m.validationViolations(), m.createdAt()
            ));
        }

        @Override
        public ProviderInstrumentMapping insert(ProviderInstrumentMapping mapping) {
            long id = idSeq.incrementAndGet();
            ProviderInstrumentMapping withId = new ProviderInstrumentMapping(
                    id, mapping.provider(), mapping.providerInstrumentId(), mapping.canonicalInstrumentId(),
                    mapping.exchange(), mapping.segment(), mapping.mappingVersion(), mapping.effectiveFrom(),
                    mapping.effectiveTo(), mapping.mappingSource(), mapping.mappingStatus(), mapping.validationStatus(),
                    mapping.validationViolations(), mapping.createdAt()
            );
            rows.put(id, withId);
            return withId;
        }

        @Override
        public long nextMappingVersion(ProviderName provider, String providerInstrumentId) {
            String k = key(provider, providerInstrumentId);
            return rows.values().stream()
                    .filter(m -> key(m.provider(), m.providerInstrumentId()).equals(k))
                    .mapToLong(ProviderInstrumentMapping::mappingVersion)
                    .max().orElse(0L) + 1;
        }

        @Override
        public long appendSyncLog(ProviderName provider, String providerInstrumentId, String canonicalInstrumentId, MappingEntryStatus entryStatus) {
            synchronized (syncLogLock) {
                long version = syncVersionSeq.incrementAndGet();
                syncLog.add(new MappingSyncLogRow(version, provider, providerInstrumentId, canonicalInstrumentId, entryStatus, Instant.now()));
                return version;
            }
        }

        @Override
        public long currentSyncVersion() {
            synchronized (syncLogLock) {
                return syncVersionSeq.get();
            }
        }

        @Override
        public List<MappingSyncLogRow> findSyncLogSince(long baseVersion) {
            synchronized (syncLogLock) {
                return syncLog.stream().filter(r -> r.syncVersion() > baseVersion).toList();
            }
        }
    }
}
