-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- 1. Exchange Holidays Table (Calendar Module)
CREATE TABLE IF NOT EXISTS exchange_holidays (
                                                 holiday_date DATE PRIMARY KEY,
                                                 description VARCHAR(128) NOT NULL,
    affected_segments TEXT[] NOT NULL,
    is_clearing_only BOOLEAN NOT NULL DEFAULT FALSE
    );

-- 2. Special Trading Sessions Table
CREATE TABLE IF NOT EXISTS special_trading_sessions (
                                                        session_date DATE PRIMARY KEY,
                                                        pre_open_start TIME NOT NULL,
                                                        trading_start TIME NOT NULL,
                                                        trading_end TIME NOT NULL,
                                                        reason VARCHAR(256) NOT NULL,
    affected_segments TEXT[] NOT NULL
    );

-- 3. Market Ticks TimescaleDB Hypertable
-- Preserves multiple updates within the same second via tick_id + system_ingress_time
-- and allows NULL for unavailable fields (e.g., OI/Volume on spot indices or LTP packets)
CREATE TABLE IF NOT EXISTS market_ticks (
                                            tick_id UUID NOT NULL,
                                            time TIMESTAMPTZ NOT NULL,
                                            system_ingress_time TIMESTAMPTZ NOT NULL,
                                            instrument_token BIGINT NOT NULL,
                                            last_price NUMERIC(12, 4) NOT NULL,
    last_traded_quantity INT,
    volume_traded BIGINT,
    average_traded_price NUMERIC(12, 4),
    open_interest BIGINT,
    open_interest_day_high BIGINT,
    open_interest_day_low BIGINT,
    exchange_timestamp TIMESTAMPTZ,
    market_depth JSONB,
    PRIMARY KEY (time, instrument_token, tick_id)
    );

SELECT create_hypertable('market_ticks', 'time', if_not_exists => TRUE);

ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS tick_id UUID;
ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS system_ingress_time TIMESTAMPTZ;
ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS market_depth JSONB;

ALTER TABLE market_ticks ALTER COLUMN last_traded_quantity DROP NOT NULL;
ALTER TABLE market_ticks ALTER COLUMN volume_traded DROP NOT NULL;
ALTER TABLE market_ticks ALTER COLUMN average_traded_price DROP NOT NULL;
ALTER TABLE market_ticks ALTER COLUMN open_interest DROP NOT NULL;
ALTER TABLE market_ticks ALTER COLUMN open_interest_day_high DROP NOT NULL;
ALTER TABLE market_ticks ALTER COLUMN open_interest_day_low DROP NOT NULL;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'market_ticks'::regclass
          AND contype = 'p'
          AND pg_get_constraintdef(oid) = 'PRIMARY KEY ("time", instrument_token)'
    ) THEN
UPDATE market_ticks SET tick_id = gen_random_uuid() WHERE tick_id IS NULL;
UPDATE market_ticks SET system_ingress_time = "time" WHERE system_ingress_time IS NULL;
ALTER TABLE market_ticks ALTER COLUMN tick_id SET NOT NULL;
ALTER TABLE market_ticks ALTER COLUMN system_ingress_time SET NOT NULL;
ALTER TABLE market_ticks DROP CONSTRAINT market_ticks_pkey;
ALTER TABLE market_ticks ADD PRIMARY KEY ("time", instrument_token, tick_id);
END IF;
END $$;

-- 4. Market Candles TimescaleDB Hypertable (Multi-Timeframe: 1m, 5m, 15m)
CREATE TABLE IF NOT EXISTS market_candles_1m (
                                                 bucket TIMESTAMPTZ NOT NULL,
                                                 instrument_token BIGINT NOT NULL,
                                                 timeframe VARCHAR(8) NOT NULL DEFAULT '1m',
    open_price NUMERIC(12, 4) NOT NULL,
    high_price NUMERIC(12, 4) NOT NULL,
    low_price NUMERIC(12, 4) NOT NULL,
    close_price NUMERIC(12, 4) NOT NULL,
    volume BIGINT NOT NULL,
    open_interest BIGINT NOT NULL,
    tick_count INT NOT NULL,
    is_closed BOOLEAN NOT NULL DEFAULT TRUE,
    is_synthetic BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (bucket, instrument_token, timeframe)
    );

SELECT create_hypertable('market_candles_1m', 'bucket', if_not_exists => TRUE);

ALTER TABLE market_candles_1m ADD COLUMN IF NOT EXISTS timeframe VARCHAR(8) NOT NULL DEFAULT '1m';
ALTER TABLE market_candles_1m ADD COLUMN IF NOT EXISTS is_synthetic BOOLEAN NOT NULL DEFAULT FALSE;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'market_candles_1m'::regclass
          AND contype = 'p'
          AND pg_get_constraintdef(oid) = 'PRIMARY KEY (bucket, instrument_token)'
    ) THEN
ALTER TABLE market_candles_1m DROP CONSTRAINT market_candles_1m_pkey;
ALTER TABLE market_candles_1m ADD PRIMARY KEY (bucket, instrument_token, timeframe);
END IF;
END $$;

-- 5. Instrument Master Versions Table
CREATE TABLE IF NOT EXISTS instrument_master_versions (
                                                          version_id UUID PRIMARY KEY,
                                                          version_number BIGSERIAL,
                                                          source_url VARCHAR(256) NOT NULL,
    total_records INT NOT NULL DEFAULT 0,
    equity_count INT NOT NULL DEFAULT 0,
    derivative_count INT NOT NULL DEFAULT 0,
    checksum_sha256 VARCHAR(256) NOT NULL,
    status VARCHAR(32) NOT NULL,
    download_duration_ms BIGINT NOT NULL DEFAULT 0,
    parse_duration_ms BIGINT NOT NULL DEFAULT 0,
    activated_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

-- 6. Exchange Instruments Table
CREATE TABLE IF NOT EXISTS exchange_instruments (
                                                    instrument_token BIGINT NOT NULL,
                                                    version_id UUID NOT NULL REFERENCES instrument_master_versions(version_id) ON DELETE CASCADE,
    exchange_token BIGINT NOT NULL,
    trading_symbol VARCHAR(64) NOT NULL,
    name VARCHAR(128),
    last_price NUMERIC(12, 4) NOT NULL DEFAULT 0,
    tick_size NUMERIC(8, 4) NOT NULL DEFAULT 0.05,
    lot_size INT NOT NULL DEFAULT 1,
    instrument_type VARCHAR(16) NOT NULL,
    segment VARCHAR(16) NOT NULL,
    exchange VARCHAR(16) NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (instrument_token, version_id)
    );