ALTER TABLE market_ticks
    ALTER COLUMN last_price TYPE NUMERIC(18, 6),
    ALTER COLUMN average_traded_price TYPE NUMERIC(18, 6);

ALTER TABLE market_candles_1m
    ALTER COLUMN open_price TYPE NUMERIC(18, 6),
    ALTER COLUMN high_price TYPE NUMERIC(18, 6),
    ALTER COLUMN low_price TYPE NUMERIC(18, 6),
    ALTER COLUMN close_price TYPE NUMERIC(18, 6);

CREATE INDEX market_candles_1m_token_bucket_idx
    ON market_candles_1m (instrument_token, bucket DESC);

ALTER TABLE market_ticks SET (
    timescaledb.compress = true,
    timescaledb.compress_segmentby = 'instrument_token',
    timescaledb.compress_orderby = 'time DESC'
);

ALTER TABLE market_candles_1m SET (
    timescaledb.compress = true,
    timescaledb.compress_segmentby = 'instrument_token',
    timescaledb.compress_orderby = 'bucket DESC'
);

CREATE TABLE candle_corrections (
    id UUID PRIMARY KEY,
    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
    bucket_start TIMESTAMPTZ NOT NULL,
    timeframe VARCHAR(8) NOT NULL,
    old_close NUMERIC(18, 6) NOT NULL,
    new_close NUMERIC(18, 6) NOT NULL,
    reason TEXT,
    applied_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX candle_corrections_token_bucket_idx
    ON candle_corrections (instrument_token, bucket_start DESC);
