package com.marketdata.historical.export;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ExportJobRepository {

    /** Inserts a new {@code PENDING} row, or no-ops (ON CONFLICT DO NOTHING) if the idempotency
     * key already exists; callers must follow with {@link #findByIdempotencyKey} to get the
     * (possibly pre-existing) row either way. */
    ExportJob insertPending(
            UUID researchDatasetId, UUID researchDatasetRevisionId, UUID canonicalInstrumentId,
            String timeframe, Instant fromTime, Instant toTime, String idempotencyKey);

    Optional<ExportJob> findByIdempotencyKey(String idempotencyKey);

    Optional<ExportJob> findById(UUID id);

    /** Transitions a {@code PENDING} or {@code FAILED} (retry) row to {@code RUNNING}.
     * @return true if a row was transitioned, false if no eligible row existed */
    boolean markRunning(UUID id);

    /** @return true if a {@code RUNNING} row was transitioned to {@code COMPLETED} */
    boolean markCompleted(
            UUID id, String objectKey, Long resolvedSnapshotId, long rowCount, long sizeBytes,
            boolean truncated, String downloadUrl, Instant downloadUrlExpiresAt);

    /** @return true if a {@code RUNNING} row was transitioned to {@code FAILED} */
    boolean markFailed(UUID id, String failureReason);

    /** {@code RUNNING} rows started before {@code olderThan} — the recovery scheduler's reclaim queue. */
    List<ExportJob> findStuckRunning(Instant olderThan);
}
