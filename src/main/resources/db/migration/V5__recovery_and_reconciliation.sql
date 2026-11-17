CREATE TABLE stream_checkpoints (
    instrument_token BIGINT PRIMARY KEY CHECK (instrument_token > 0),
    last_tick_time TIMESTAMPTZ NOT NULL,
    last_candle_bucket TIMESTAMPTZ,
    last_cumulative_volume BIGINT NOT NULL DEFAULT 0,
    last_open_interest BIGINT NOT NULL DEFAULT 0,
    instance_id TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE data_gap_records (
    gap_id UUID PRIMARY KEY,
    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
    connection_id TEXT,
    gap_start_time TIMESTAMPTZ NOT NULL,
    gap_end_time TIMESTAMPTZ NOT NULL,
    recovered_candles_count INTEGER NOT NULL DEFAULT 0,
    recovery_source VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    error_message TEXT,
    detected_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ,
    CONSTRAINT data_gap_records_time_check CHECK (gap_end_time >= gap_start_time)
);

CREATE INDEX data_gap_records_status_detected_idx
    ON data_gap_records (status, detected_at);

CREATE TABLE eod_reconciliation_reports (
    report_id UUID NOT NULL UNIQUE,
    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
    trading_date DATE NOT NULL,
    total_bars_evaluated INTEGER NOT NULL DEFAULT 0,
    matched_bars INTEGER NOT NULL DEFAULT 0,
    discrepancies_found INTEGER NOT NULL DEFAULT 0,
    healed_bars INTEGER NOT NULL DEFAULT 0,
    missing_bars_backfilled INTEGER NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL,
    executed_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT eod_reconciliation_reports_pkey PRIMARY KEY (instrument_token, trading_date)
);

CREATE INDEX eod_reconciliation_reports_date_token_idx
    ON eod_reconciliation_reports (trading_date, instrument_token);
