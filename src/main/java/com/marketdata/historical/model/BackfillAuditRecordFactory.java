package com.marketdata.historical.model;

import java.util.List;

/**
 * Assembles a {@link BackfillAuditRecord} from a job's persisted progress plus its rejected
 * chunks. Extracted as a shared helper (Batch 4.3) so {@code HistoricalDataServiceImpl} and
 * {@code DatasetManifestService} compute the exact same reconciliation summary from the same
 * two inputs, rather than each re-deriving {@code pendingChunks} independently and risking
 * divergence.
 */
public final class BackfillAuditRecordFactory {

    private BackfillAuditRecordFactory() {
    }

    public static BackfillAuditRecord from(BackfillJobProgress job, List<BackfillChunkFailure> rejectedChunks) {
        int pendingChunks = Math.max(job.totalChunks() - job.completedChunks() - rejectedChunks.size(), 0);
        return new BackfillAuditRecord(
                job.jobId(),
                job.instrumentToken(),
                job.totalChunks(),
                job.completedChunks(),
                rejectedChunks.size(),
                pendingChunks,
                job.totalCandlesPersisted(),
                job.state(),
                rejectedChunks
        );
    }
}
