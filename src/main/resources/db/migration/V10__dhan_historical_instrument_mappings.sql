CREATE TABLE dhan_historical_instrument_mappings (
    instrument_token BIGINT NOT NULL,
    version_id UUID NOT NULL,
    security_id VARCHAR(32) NOT NULL,
    exchange_segment VARCHAR(32) NOT NULL,
    dhan_instrument VARCHAR(32) NOT NULL,
    identity_exchange VARCHAR(16) NOT NULL,
    identity_segment VARCHAR(16) NOT NULL,
    identity_underlying VARCHAR(64),
    identity_symbol VARCHAR(64) NOT NULL,
    identity_instrument_type VARCHAR(16) NOT NULL,
    identity_expiry DATE,
    identity_strike NUMERIC(18, 6),
    identity_option_right VARCHAR(2),
    identity_lot_size INT NOT NULL,
    identity_tick_size NUMERIC(12, 6) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (instrument_token),
    CONSTRAINT fk_dhan_mapping_instrument_snapshot
        FOREIGN KEY (instrument_token, version_id)
        REFERENCES exchange_instruments (instrument_token, version_id)
        ON DELETE CASCADE,
    CONSTRAINT uq_dhan_provider_contract
        UNIQUE (security_id, exchange_segment, dhan_instrument),
    CONSTRAINT ck_dhan_identity_type
        CHECK (identity_instrument_type IN ('EQ', 'PREF', 'FUT', 'CE', 'PE', 'INDEX', 'COMMODITY')),
    CONSTRAINT ck_dhan_identity_option_right
        CHECK (identity_option_right IS NULL OR identity_option_right IN ('CE', 'PE')),
    CONSTRAINT ck_dhan_identity_lot_size
        CHECK (identity_lot_size >= 0),
    CONSTRAINT ck_dhan_identity_tick_size
        CHECK (identity_tick_size > 0),
    CONSTRAINT ck_dhan_identity_contract
        CHECK (
            (identity_instrument_type IN ('CE', 'PE') AND identity_expiry IS NOT NULL
             AND identity_strike IS NOT NULL AND identity_option_right = identity_instrument_type)
            OR (identity_instrument_type = 'FUT' AND identity_expiry IS NOT NULL
                AND identity_strike IS NULL AND identity_option_right IS NULL)
            OR (identity_instrument_type NOT IN ('CE', 'PE', 'FUT')
                AND identity_expiry IS NULL AND identity_strike IS NULL AND identity_option_right IS NULL)
        )
);
