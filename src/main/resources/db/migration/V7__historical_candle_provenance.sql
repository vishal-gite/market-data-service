ALTER TABLE market_candles_1m
    ADD COLUMN data_source VARCHAR(16) NOT NULL DEFAULT 'LIVE',
    ADD COLUMN source_provider VARCHAR(32) NOT NULL DEFAULT 'LIVE',
    ADD COLUMN source_updated_at TIMESTAMPTZ,
    ALTER COLUMN open_interest DROP NOT NULL;

ALTER TABLE market_candles_1m
    ALTER COLUMN source_updated_at SET DEFAULT NOW();

ALTER TABLE historical_backfill_jobs
    ADD COLUMN is_derivative BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE market_candles_1m
    ADD CONSTRAINT market_candles_1m_data_source_check
        CHECK (data_source IN ('LIVE', 'HISTORICAL'));

CREATE UNIQUE INDEX historical_chunk_executions_job_window_uidx
    ON historical_chunk_executions (job_id, chunk_start_time, chunk_end_time);

CREATE INDEX market_candles_1m_source_token_bucket_idx
    ON market_candles_1m (data_source, instrument_token, bucket DESC);

CREATE INDEX derivative_contracts_backfill_discovery_idx
    ON derivative_contracts (upper(underlying), expiry_date, strike_price, option_type, instrument_token, version_id);

CREATE INDEX exchange_indices_backfill_symbol_idx
    ON exchange_instruments (upper(trading_symbol), instrument_token, version_id)
    WHERE instrument_type = 'INDEX';

CREATE INDEX exchange_indices_backfill_name_idx
    ON exchange_instruments (upper(name), instrument_token, version_id)
    WHERE instrument_type = 'INDEX';
