CREATE INDEX exchange_instruments_version_symbol_idx
    ON exchange_instruments (version_id, trading_symbol);

CREATE INDEX exchange_instruments_token_idx
    ON exchange_instruments (instrument_token);

CREATE TABLE derivative_contracts (
    version_id UUID NOT NULL REFERENCES instrument_master_versions (version_id),
    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
    underlying TEXT NOT NULL,
    expiry_date DATE NOT NULL,
    strike_price NUMERIC(18, 6),
    option_type VARCHAR(8),
    lot_size INTEGER NOT NULL DEFAULT 1,
    tick_size NUMERIC(18, 6) NOT NULL,
    contract_type VARCHAR(16) NOT NULL,
    trading_symbol TEXT NOT NULL,
    exchange VARCHAR(16) NOT NULL,
    CONSTRAINT derivative_contracts_pkey PRIMARY KEY (version_id, instrument_token)
);

CREATE UNIQUE INDEX instrument_master_versions_version_number_uidx
    ON instrument_master_versions (version_number);

CREATE INDEX instrument_master_versions_status_idx
    ON instrument_master_versions (status, version_number DESC);

CREATE INDEX derivative_contracts_version_underlying_expiry_idx
    ON derivative_contracts (version_id, underlying, expiry_date, strike_price, option_type);
