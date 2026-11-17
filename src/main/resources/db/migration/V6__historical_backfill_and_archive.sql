CREATE TABLE historical_backfill_jobs (
    job_id UUID PRIMARY KEY,
    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
    trading_symbol TEXT NOT NULL,
    timeframe VARCHAR(32) NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL,
    total_chunks INTEGER NOT NULL DEFAULT 0,
    completed_chunks INTEGER NOT NULL DEFAULT 0,
    total_candles_persisted BIGINT NOT NULL DEFAULT 0,
    state VARCHAR(32) NOT NULL,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT historical_backfill_jobs_time_check CHECK (end_time >= start_time)
);

CREATE INDEX historical_backfill_jobs_token_created_idx
    ON historical_backfill_jobs (instrument_token, created_at DESC);

CREATE INDEX historical_backfill_jobs_state_updated_idx
    ON historical_backfill_jobs (state, updated_at);

CREATE TABLE historical_chunk_executions (
    chunk_id UUID PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES historical_backfill_jobs (job_id),
    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
    chunk_start_time TIMESTAMPTZ NOT NULL,
    chunk_end_time TIMESTAMPTZ NOT NULL,
    candles_received INTEGER NOT NULL DEFAULT 0,
    execution_duration_ms BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL,
    failure_reason TEXT,
    executed_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT historical_chunk_executions_time_check CHECK (chunk_end_time >= chunk_start_time)
);

CREATE INDEX historical_chunk_executions_job_idx
    ON historical_chunk_executions (job_id, executed_at);

CREATE TABLE archive_manifests (
    manifest_id UUID PRIMARY KEY,
    trading_date DATE NOT NULL,
    target_table VARCHAR(128) NOT NULL,
    storage_uri TEXT NOT NULL,
    record_count BIGINT NOT NULL DEFAULT 0,
    compressed_size_bytes BIGINT NOT NULL DEFAULT 0,
    checksum_sha256 VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ
);

CREATE INDEX archive_manifests_verified_lookup_idx
    ON archive_manifests (trading_date, target_table)
    WHERE status = 'VERIFIED';
