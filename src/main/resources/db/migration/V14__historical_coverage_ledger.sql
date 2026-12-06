-- Capability E (FUTURE_CAPABILITY_RECOMMENDATIONS.md / Phase 3 risk register):
-- per-instrument/per-day historical data coverage ledger and gap detection.
-- Purely additive: a new reconciliation table, no changes to existing tables.
CREATE TABLE historical_coverage_ledger (
    instrument_token BIGINT NOT NULL CHECK (instrument_token > 0),
    trading_symbol TEXT NOT NULL,
    timeframe VARCHAR(8) NOT NULL,
    trading_date DATE NOT NULL,
    is_derivative BOOLEAN NOT NULL DEFAULT FALSE,
    candle_count INTEGER NOT NULL DEFAULT 0,
    expected_candle_count INTEGER NOT NULL DEFAULT 0,
    status VARCHAR(16) NOT NULL,
    first_candle TIMESTAMPTZ,
    last_candle TIMESTAMPTZ,
    checked_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT historical_coverage_ledger_status_check
        CHECK (status IN ('COMPLETE', 'PARTIAL', 'MISSING')),
    PRIMARY KEY (instrument_token, timeframe, trading_date)
);

-- Fast lookup of open gaps (the primary consumer query for this table).
CREATE INDEX historical_coverage_ledger_gap_idx
    ON historical_coverage_ledger (trading_date, instrument_token)
    WHERE status <> 'COMPLETE';

CREATE INDEX historical_coverage_ledger_checked_at_idx
    ON historical_coverage_ledger (checked_at);
