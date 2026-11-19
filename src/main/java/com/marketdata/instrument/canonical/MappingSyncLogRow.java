package com.marketdata.instrument.canonical;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * One row of the append-only {@code mapping_sync_log} table: records that, as of
 * {@code syncVersion}, (provider, providerInstrumentId) became {@code entryStatus}
 * (and if ACTIVE, resolves to {@code canonicalInstrumentId}).
 */
public record MappingSyncLogRow(
        long syncVersion,
        ProviderName provider,
        String providerInstrumentId,
        String canonicalInstrumentId,
        MappingEntryStatus entryStatus,
        Instant recordedAt
) {
}
