package com.marketdata.instrument.snapshot;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import com.marketdata.instrument.canonical.ProviderName;

/**
 * Metadata row for one provider instrument-master snapshot attempt. {@code totalParsed}/
 * {@code totalPersisted} let a caller distinguish "every parsed row was persisted"
 * ({@link SnapshotRunStatus#COMPLETED}) from a run where some rows were dropped
 * ({@link SnapshotRunStatus#PARTIAL}), without having to recount
 * {@code provider_instrument_master_snapshots} rows.
 */
public record InstrumentMasterSnapshotRun(
        UUID runId,
        ProviderName provider,
        LocalDate snapshotDate,
        Instant startedAt,
        Instant completedAt,
        SnapshotRunStatus status,
        Integer totalParsed,
        Integer totalPersisted,
        String failureReason,
        Instant createdAt
) {
}
