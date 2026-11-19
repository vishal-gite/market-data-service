package com.marketdata.instrument.canonical;

import java.util.List;
import java.util.Optional;

/** Persistence port for versioned provider -> canonical instrument mappings. */
public interface ProviderInstrumentMappingRepository {

    /**
     * The currently-active mapping row for (provider, providerInstrumentId), if any —
     * regardless of its validation status (callers that need "is this resolvable
     * right now" must additionally check {@link ProviderInstrumentMapping#isResolvableAt}).
     */
    Optional<ProviderInstrumentMapping> findActiveMapping(ProviderName provider, String providerInstrumentId);

    /** Every mapping version ever recorded for (provider, providerInstrumentId), oldest first. */
    List<ProviderInstrumentMapping> findMappingHistory(ProviderName provider, String providerInstrumentId);

    /** Every currently-active mapping row, across all providers. */
    List<ProviderInstrumentMapping> findAllActive();

    /**
     * Marks the given mapping row's status as {@code newStatus} and closes its
     * validity window at {@code effectiveTo} (used when superseding/revoking a
     * prior active mapping before inserting its replacement).
     */
    void closeMapping(long mappingId, java.time.Instant effectiveTo, MappingStatus newStatus);

    /** Inserts a brand-new mapping version row and returns it (with its assigned id). */
    ProviderInstrumentMapping insert(ProviderInstrumentMapping mapping);

    /** The next monotonically increasing version number for (provider, providerInstrumentId). */
    long nextMappingVersion(ProviderName provider, String providerInstrumentId);

    /**
     * Appends one row to the append-only {@code mapping_sync_log} and returns the
     * {@code sync_version} assigned to it (the table's own auto-increment id).
     */
    long appendSyncLog(ProviderName provider, String providerInstrumentId, String canonicalInstrumentId, MappingEntryStatus entryStatus);

    /** The highest {@code sync_version} currently recorded (0 if the log is empty). */
    long currentSyncVersion();

    /** Every sync-log row with {@code sync_version > baseVersion}, oldest first. */
    List<MappingSyncLogRow> findSyncLogSince(long baseVersion);
}
