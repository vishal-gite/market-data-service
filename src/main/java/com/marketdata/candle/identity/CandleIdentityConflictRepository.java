package com.marketdata.candle.identity;

import java.util.List;

/**
 * Durable persistence for {@link CandleIdentityConflict} rows (Part 1 remediation follow-up).
 * {@link #record(CandleIdentityConflict)} must never throw in a way that aborts the caller's
 * upsert transaction over a best-effort audit write; implementations should catch and log
 * persistence failures rather than propagate them.
 */
public interface CandleIdentityConflictRepository {

    /** Durably records a rejected-write conflict for later operator review. */
    void record(CandleIdentityConflict conflict);

    /** Returns the most recent unresolved conflicts, oldest first, up to {@code limit}. */
    List<CandleIdentityConflict> findUnresolved(int limit);

    /** Marks a conflict as reviewed/reconciled by an operator. */
    void markResolved(java.util.UUID id, String resolutionNote);
}
