package com.marketdata.historical.rollingoption;

import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.repository.ArchivePublicationCounts;

import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface RollingOptionIngestionRepository {

    void createJob(RollingOptionIngestionJob job);

    Optional<RollingOptionIngestionJob> findJobById(UUID jobId);

    List<RollingOptionIngestionJob> findResumableJobs();

    /** Recomputes completed-chunk/observation totals from {@code rolling_option_chunk_executions}, matching the
     *  {@code reconcileJobProgress} convention used by {@code HistoricalBackfillRepository}. */
    void reconcileJobProgress(UUID jobId, BackfillJobState state, String errorMessage);

    boolean cancelJob(UUID jobId);

    List<RollingOptionChunkTask> findSuccessfulChunks(UUID jobId, String strike);

    void recordChunkAudit(
            UUID chunkId, UUID jobId, String strike, String optionType,
            LocalDate from, LocalDate to, int observationsReceived, long durationMs,
            String status, String failureReason);

    /**
     * Atomically upserts a batch of observations for one (job, chunk) execution AND inserts the
     * corresponding durable archival-intent row into {@code rolling_option_publication_outbox}
     * in the SAME database transaction (Task 2.3/2.4: candle-equivalent of R1.10's atomic
     * archival-intent guarantee, applied to the rolling-option data category).
     *
     * @return the logical event id of the inserted outbox row, for the fast-path dispatch nudge.
     */
    UUID batchUpsertObservationsWithArchiveIntent(
            Collection<RollingOptionObservation> observations, UUID sourceJobId, UUID sourceChunkId,
            UUID rollingSeriesId, int schemaVersion, int intervalMinutes);

    /** Distinct-identity publication counters for this job, sourced from the outbox (Task 2.4). */
    Optional<ArchivePublicationCounts> findArchivePublicationCounts(UUID jobId);
}
