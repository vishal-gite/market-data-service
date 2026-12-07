-- Batch 2 (R1.10/R1.11/R1.12/R1.13): durable transactional outbox for ALL data-lake
-- archive publication (historical backfill, live-correction, live-normal-close), generalizing
-- the proven candle_correction_outbox pattern (V25) which only ever covered a correction's OWN
-- Kafka topic, never the separate data-lake archive-topic publish.
--
-- Problems being closed:
--   * R1.10: HistoricalArchiveSpooler's disk write-ahead happened only AFTER a separate,
--     non-transactional call following the candle's own DB commit -- a crash in that window
--     permanently lost archival intent with no recovery path. Historical-backfill and
--     live-normal-close callers now insert into this table from the SAME @Transactional
--     repository method that performs the candle write itself.
--   * R1.11: HistoricalArchiveRecord.recordId was always a fresh UUID.randomUUID() on every
--     publish/retry, so a retried publish became an indistinguishable new logical observation.
--     logical_event_id here is deterministic (derived from canonical instrument + provider +
--     timeframe + bucket + source system + revision) and is the row's PRIMARY KEY, enforced
--     durably via ON CONFLICT (logical_event_id) DO NOTHING on insert.
--   * R1.12: HistoricalArchiveSpooler#acknowledge() read/filtered/rewrote the ENTIRE spool
--     file on every single acknowledgement. Acknowledging a row here is a single indexed
--     UPDATE ... WHERE logical_event_id = :id, O(1) regardless of backlog size.
--   * R1.13: candle_correction_outbox (V25) never reclaimed a row stuck in DISPATCHING after
--     a worker crashed mid-dispatch (claimBatch/claimById only ever matched status='PENDING').
--     This table's claim queries (see JdbcHistoricalArchiveOutboxRepository) additionally
--     reclaim DISPATCHING rows whose last_attempt_at is older than a lease timeout, and the
--     same stale-claim reclaim fix is applied to the existing candle_correction_outbox table
--     by JdbcCandleCorrectionOutboxRepository without requiring any schema change there (it
--     already has a last_attempt_at column set at claim time, now reused as the lease clock).
CREATE TABLE historical_archive_outbox (
    logical_event_id UUID NOT NULL PRIMARY KEY,
    canonical_instrument_id UUID NOT NULL,
    provider TEXT NOT NULL,
    instrument_token BIGINT NOT NULL,
    timeframe TEXT NOT NULL,
    bucket_start_time TIMESTAMPTZ NOT NULL,
    source_system TEXT NOT NULL,
    revision INT NOT NULL DEFAULT 0,
    source_job_id UUID,
    source_chunk_id UUID,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DISPATCHING', 'PUBLISHED', 'FAILED')),
    attempt_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_attempt_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ
);

-- Scheduled dispatcher sweep: only ever scans not-yet-published rows, oldest first.
CREATE INDEX historical_archive_outbox_pending_idx
    ON historical_archive_outbox (created_at)
    WHERE status IN ('PENDING', 'DISPATCHING');

-- R1.14 reconciliation: distinct-identity accounting per historical-backfill job. Only
-- populated for source_system = 'S1-HISTORICAL-BACKFILL' rows (the only ones with a real
-- historical_backfill_jobs row behind source_job_id); live-path pseudo job ids are excluded
-- by the repository query, not by a partial index, since both pseudo ids are shared constants
-- across many rows and are not meaningfully "per job".
CREATE INDEX historical_archive_outbox_job_idx
    ON historical_archive_outbox (source_job_id)
    WHERE source_job_id IS NOT NULL;
