package com.marketdata.instrument.snapshot;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.ProviderName;

/** Persistence port for provider instrument-master point-in-time snapshots (Phase 4 Batch 4.1). */
public interface InstrumentMasterSnapshotRepository {

    /** One entry queued for persistence: a provider-native id plus its parsed attributes. */
    record PendingEntry(String providerInstrumentId, CanonicalInstrumentAttributes attributes) {
    }

    /** Creates a new {@code IN_PROGRESS} run row and returns its generated id. */
    UUID startRun(ProviderName provider, LocalDate snapshotDate);

    /**
     * Batch-persists the given entries against an existing run. Duplicate
     * {@code providerInstrumentId} values within the same run (e.g. a provider source file
     * repeating a row) are collapsed rather than rejected. Returns the number of distinct
     * rows actually persisted (may be less than {@code entries.size()} if duplicates were
     * collapsed).
     */
    int appendEntries(UUID runId, ProviderName provider, LocalDate snapshotDate, List<PendingEntry> entries);

    /**
     * Marks a run terminal: {@link SnapshotRunStatus#COMPLETED} if {@code totalPersisted ==
     * totalParsed}, otherwise {@link SnapshotRunStatus#PARTIAL}.
     */
    void completeRun(UUID runId, int totalParsed, int totalPersisted);

    /** Marks a run {@link SnapshotRunStatus#FAILED} with a human-readable reason. */
    void failRun(UUID runId, String failureReason);

    Optional<InstrumentMasterSnapshotRun> findRun(UUID runId);

    /**
     * The most recent run for {@code provider} with {@code snapshotDate <= asOfDate} whose
     * status is {@link SnapshotRunStatus#COMPLETED} or {@link SnapshotRunStatus#PARTIAL} --
     * i.e. the best available point-in-time reconstruction of that provider's instrument
     * master as it existed on or before {@code asOfDate}. Never returns an
     * {@link SnapshotRunStatus#IN_PROGRESS} or {@link SnapshotRunStatus#FAILED} run.
     */
    Optional<InstrumentMasterSnapshotRun> findLatestUsableRun(ProviderName provider, LocalDate asOfDate);

    /** Every snapshot entry recorded for the given run. */
    List<InstrumentMasterSnapshotEntry> findEntriesForRun(UUID runId);
}
