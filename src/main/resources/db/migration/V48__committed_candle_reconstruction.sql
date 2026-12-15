-- Committed exchange-wire observations carry an immutable provider qualification.
-- Older retained rows stay unqualified until an explicitly scoped replay verifies their provenance.
ALTER TABLE IF EXISTS market_ticks ADD COLUMN candle_provider VARCHAR(16);

CREATE TABLE live_candle_rebuild (
    provider VARCHAR(16) NOT NULL,
    canonical_id UUID NOT NULL,
    instrument_token BIGINT NOT NULL,
    bucket TIMESTAMPTZ NOT NULL,
    ready_at TIMESTAMPTZ NOT NULL,
    last_error TEXT,
    PRIMARY KEY (provider, canonical_id, instrument_token, bucket)
);
CREATE INDEX live_candle_rebuild_ready_idx ON live_candle_rebuild (ready_at, bucket);
