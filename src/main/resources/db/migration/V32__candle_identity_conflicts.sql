-- Part 1 remediation follow-up (post Task 1.1/1.2 review): durable, queryable record of
-- every candle identity conflict detected by the cross-provider/cross-instrument-identity
-- upsert guards in JdbcCandleRepository.upsertBatch() and
-- JdbcHistoricalBackfillRepository.batchUpsertHistoricalCandles().
--
-- Why this table exists: a WARN log line plus a Micrometer counter tells an operator THAT
-- a conflict happened, but not WHAT was rejected -- the candidate row's values are lost the
-- moment the guarded UPDATE is skipped. This table durably preserves the rejected
-- candidate's full payload (and what little is known about the row it conflicted with) so a
-- human can review and, if appropriate, manually reconcile it later. This directly satisfies
-- "recoverability of rejected conflicting records" -- WARN logging alone is not sufficient to
-- establish data integrity for a production financial-data system.
CREATE TABLE candle_identity_conflicts (
    id                          UUID PRIMARY KEY,
    detected_at                 TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    conflict_path               VARCHAR(16) NOT NULL,   -- 'LIVE' or 'HISTORICAL'
    instrument_token            BIGINT NOT NULL,
    bucket                      TIMESTAMPTZ NOT NULL,
    timeframe                   VARCHAR(16) NOT NULL,
    existing_data_source        VARCHAR(16),
    existing_source_provider    VARCHAR(32),
    existing_canonical_instrument_id   UUID,
    candidate_source_provider    VARCHAR(32),
    candidate_canonical_instrument_id  UUID,
    candidate_open_price        NUMERIC(18,6),
    candidate_high_price        NUMERIC(18,6),
    candidate_low_price         NUMERIC(18,6),
    candidate_close_price       NUMERIC(18,6),
    candidate_volume            BIGINT,
    candidate_open_interest     BIGINT,
    resolved                    BOOLEAN NOT NULL DEFAULT FALSE,
    resolution_note             TEXT,
    resolved_at                 TIMESTAMPTZ
);

CREATE INDEX idx_candle_identity_conflicts_unresolved
    ON candle_identity_conflicts (detected_at)
    WHERE resolved = FALSE;

CREATE INDEX idx_candle_identity_conflicts_instrument
    ON candle_identity_conflicts (instrument_token, bucket, timeframe);
