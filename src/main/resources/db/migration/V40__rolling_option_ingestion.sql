-- Batch 4 (Task 2.2/2.3/2.4): durable orchestration, chunking/checkpointing and persistence
-- for Dhan's ATM-relative rolling-options historical series (POST /v2/charts/rollingoption).
--
-- Deliberately NOT the historical_backfill_jobs/historical_chunk_executions/candle tables:
-- a rolling-option series has no canonical instrument identity and no exact-contract identity
-- (see RollingOptionObservation's javadoc) -- merging it into the exact-contract candle schema
-- would silently misattribute OHLCV data to the wrong instrument identity or invent one that
-- does not exist. This is a parallel, structurally similar but data-model-distinct schema.
--
-- rolling_option_ingestion_jobs: one row per submitted ingestion request. A single job can
-- cover multiple ATM-relative strike selections (strike_selections, a JSON array) -- Task 2.2's
-- "bounded orchestration where the provider API permits only individual selections per
-- request" -- fanned out internally into one rolling_option_chunk_executions row per
-- (strike, date-chunk) combination.
CREATE TABLE rolling_option_ingestion_jobs (
    job_id UUID PRIMARY KEY,
    provider TEXT NOT NULL DEFAULT 'DHAN',
    underlying_security_id TEXT NOT NULL,
    exchange_segment TEXT NOT NULL,
    instrument_type TEXT NOT NULL,
    expiry_flag TEXT NOT NULL,
    expiry_code INT NOT NULL,
    strike_selections JSONB NOT NULL,
    option_type TEXT NOT NULL,
    interval_minutes INT NOT NULL,
    required_fields JSONB NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    total_chunks INT NOT NULL DEFAULT 0,
    completed_chunks INT NOT NULL DEFAULT 0,
    total_observations_persisted BIGINT NOT NULL DEFAULT 0,
    state VARCHAR(32) NOT NULL,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT rolling_option_ingestion_jobs_date_check CHECK (end_date >= start_date)
);

CREATE INDEX rolling_option_ingestion_jobs_underlying_idx
    ON rolling_option_ingestion_jobs (underlying_security_id, created_at DESC);

CREATE INDEX rolling_option_ingestion_jobs_state_updated_idx
    ON rolling_option_ingestion_jobs (state, updated_at);

-- One row per (job, strike selection, date-chunk) execution attempt -- Task 2.3's
-- "independent tracking of each rolling-series request combination". strike/option_type are
-- carried per-row (not just via job_id) because a single job may fan out across multiple
-- strike selections, each independently resumable/retryable.
CREATE TABLE rolling_option_chunk_executions (
    chunk_id UUID PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES rolling_option_ingestion_jobs (job_id),
    strike TEXT NOT NULL,
    option_type TEXT NOT NULL,
    chunk_start_date DATE NOT NULL,
    chunk_end_date DATE NOT NULL,
    observations_received INT NOT NULL DEFAULT 0,
    execution_duration_ms BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL,
    failure_reason TEXT,
    executed_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT rolling_option_chunk_executions_date_check CHECK (chunk_end_date >= chunk_start_date)
);

CREATE INDEX rolling_option_chunk_executions_job_idx
    ON rolling_option_chunk_executions (job_id, executed_at);

-- rolling_series_id is a deterministic identity (see RollingOptionIdentity) derived from
-- provider + underlying + exchange segment + instrument type + expiry flag/code + strike +
-- option type + interval -- stable across retries/resumes (Task 2.2's "dedicated rolling-series
-- identity distinct from canonical listed-contract identity").
--
-- UNIQUE (rolling_series_id, observation_time, schema_version) is the durable idempotency
-- constraint (Task 2.3 item 1/2/3): re-running a completed chunk or replaying a duplicate
-- provider response upserts the same logical row rather than creating a duplicate.
CREATE TABLE rolling_option_observations (
    id BIGSERIAL PRIMARY KEY,
    rolling_series_id UUID NOT NULL,
    provider TEXT NOT NULL,
    underlying_security_id TEXT NOT NULL,
    exchange_segment TEXT NOT NULL,
    instrument_type TEXT NOT NULL,
    expiry_flag TEXT NOT NULL,
    expiry_code INT NOT NULL,
    strike TEXT NOT NULL,
    option_type TEXT NOT NULL,
    interval_minutes INT NOT NULL,
    observation_time TIMESTAMPTZ NOT NULL,
    trading_date DATE NOT NULL,
    open_price NUMERIC(18, 4),
    high_price NUMERIC(18, 4),
    low_price NUMERIC(18, 4),
    close_price NUMERIC(18, 4),
    volume BIGINT,
    open_interest BIGINT,
    actual_strike NUMERIC(18, 4),
    underlying_spot NUMERIC(18, 4),
    implied_volatility NUMERIC(10, 4),
    source_job_id UUID NOT NULL REFERENCES rolling_option_ingestion_jobs (job_id),
    source_chunk_id UUID NOT NULL REFERENCES rolling_option_chunk_executions (chunk_id),
    schema_version INT NOT NULL DEFAULT 1,
    data_quality_state VARCHAR(32) NOT NULL DEFAULT 'VALID',
    revision INT NOT NULL DEFAULT 0,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT rolling_option_observations_identity_unique
        UNIQUE (rolling_series_id, observation_time, schema_version)
);

CREATE INDEX rolling_option_observations_series_time_idx
    ON rolling_option_observations (rolling_series_id, observation_time);

CREATE INDEX rolling_option_observations_underlying_date_idx
    ON rolling_option_observations (underlying_security_id, trading_date);

-- Transactional outbox for durable Kafka archival of rolling-option observation batches,
-- mirroring the proven historical_archive_outbox (V38) pattern: the archive-intent row is
-- inserted in the SAME database transaction as the observation batch upsert, so a crash
-- between DB commit and Kafka publish leaves a durably recoverable, idempotent pending
-- record rather than silently losing archival intent (Task 2.3's durability requirement,
-- reapplied here for the rolling-option data category per Batch 2's R1.10-R1.13 precedent).
CREATE TABLE rolling_option_publication_outbox (
    logical_event_id UUID NOT NULL PRIMARY KEY,
    rolling_series_id UUID NOT NULL,
    source_job_id UUID NOT NULL,
    source_chunk_id UUID NOT NULL,
    observation_count INT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DISPATCHING', 'PUBLISHED', 'FAILED')),
    attempt_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_attempt_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ
);

CREATE INDEX rolling_option_publication_outbox_pending_idx
    ON rolling_option_publication_outbox (created_at)
    WHERE status IN ('PENDING', 'DISPATCHING');

CREATE INDEX rolling_option_publication_outbox_job_idx
    ON rolling_option_publication_outbox (source_job_id);
