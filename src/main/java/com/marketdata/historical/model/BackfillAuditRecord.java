package com.marketdata.historical.model;

import java.util.List;
import java.util.UUID;

/**
 * Reconciliation summary for a single historical backfill job: how many chunks were
 * requested versus how many actually succeeded, failed, or remain pending, plus the
 * full list of rejected/failed chunks so they stay traceable instead of being
 * silently absorbed into an aggregate count.
 */
public record BackfillAuditRecord(
        UUID jobId,
        long instrumentToken,
        int totalChunksRequested,
        int chunksSucceeded,
        int chunksFailed,
        int chunksPending,
        long candlesPersisted,
        BackfillJobState state,
        List<BackfillChunkFailure> rejectedChunks
) {}
