package com.marketdata.instrument.snapshot;

/**
 * Lifecycle state of a {@link InstrumentMasterSnapshotRun}. A run must only ever be
 * presented as authoritative/queryable history once it reaches {@link #COMPLETED} (or,
 * with explicit caller tolerance, {@link #PARTIAL}) -- {@link #IN_PROGRESS} and
 * {@link #FAILED} runs must never masquerade as a complete point-in-time snapshot.
 */
public enum SnapshotRunStatus {
    /** Run has started but not yet finished (or crashed without ever reaching a terminal state). */
    IN_PROGRESS,
    /** Every row the provider returned was successfully parsed and persisted. */
    COMPLETED,
    /** At least one row failed to persist, but the run otherwise finished. */
    PARTIAL,
    /** The run could not meaningfully complete (e.g. the provider download itself failed). */
    FAILED
}
