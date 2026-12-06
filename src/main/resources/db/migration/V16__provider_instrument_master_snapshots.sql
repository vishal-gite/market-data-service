-- Phase 4 Batch 4.1: provider instrument master point-in-time snapshot archival.
--
-- Problem being solved: `provider_instrument_mappings` (V11) only records a provider
-- token once the system has explicitly resolved/registered it to a canonical instrument.
-- A contract that existed in a provider's instrument master but was never referenced by
-- any sync/registration run (e.g. an illiquid contract the canonical-mapping layer never
-- saw) leaves no trace. This migration adds a dedicated, append-only archive of the
-- *complete* instrument master returned by each provider on each sync run, independent of
-- canonical-mapping registration outcomes. It is forward-looking only: it cannot recover
-- snapshots for dates before this capability is deployed.
--
-- Snapshot lifecycle: a run starts IN_PROGRESS, and is only marked COMPLETED if every
-- parsed row was persisted; if some rows failed to persist it is marked PARTIAL; if the
-- run could not even be attempted/finished it is marked FAILED. Callers must only treat
-- COMPLETED (and, with explicit tolerance, PARTIAL) runs as authoritative -- an IN_PROGRESS
-- or FAILED run must never be presented as a complete snapshot.

CREATE TABLE instrument_master_snapshot_runs (
    run_id UUID NOT NULL PRIMARY KEY,
    provider VARCHAR(16) NOT NULL,
    snapshot_date DATE NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    run_status VARCHAR(16) NOT NULL,
    total_parsed INTEGER,
    total_persisted INTEGER,
    failure_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_snapshot_run_provider
        CHECK (provider IN ('KITE', 'DHAN', 'ANGEL_ONE')),
    CONSTRAINT ck_snapshot_run_status
        CHECK (run_status IN ('IN_PROGRESS', 'COMPLETED', 'PARTIAL', 'FAILED'))
);

-- Supports "latest completed/partial run for provider X on or before date D" lookups
-- (point-in-time instrument master reconstruction) without a full-table scan.
CREATE INDEX instrument_master_snapshot_runs_lookup_idx
    ON instrument_master_snapshot_runs (provider, snapshot_date DESC, run_status);

-- One row per instrument observed in a given run. Deliberately NOT tied to
-- canonical_instruments/provider_instrument_mappings: this table's purpose is to answer
-- "what did the provider's instrument master actually contain", not "what the system
-- resolved". Structured-subset storage (not raw JSONB) per the approved design decision.
CREATE TABLE provider_instrument_master_snapshots (
    id BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES instrument_master_snapshot_runs (run_id),
    provider VARCHAR(16) NOT NULL,
    snapshot_date DATE NOT NULL,
    -- Provider-native identifier, kept as a string (never a numeric type) to avoid
    -- precision/overflow loss for composite Dhan/Angel One tokens.
    provider_instrument_id VARCHAR(64) NOT NULL,
    instrument_class VARCHAR(16) NOT NULL,
    underlying VARCHAR(64),
    expiry_date DATE,
    strike_price NUMERIC(18, 6),
    option_type VARCHAR(2),
    exchange VARCHAR(16) NOT NULL,
    segment VARCHAR(16) NOT NULL,
    lot_size INTEGER,
    tick_size NUMERIC(18, 6),
    trading_symbol VARCHAR(64) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_snapshot_entry_provider
        CHECK (provider IN ('KITE', 'DHAN', 'ANGEL_ONE')),
    CONSTRAINT ck_snapshot_entry_instrument_class
        CHECK (instrument_class IN ('INDEX', 'EQUITY', 'FUTURE', 'OPTION')),
    CONSTRAINT ck_snapshot_entry_option_type
        CHECK (option_type IS NULL OR option_type IN ('CE', 'PE')),
    -- A given provider instrument id must appear at most once within a single run;
    -- duplicate rows in a provider's source file are collapsed, not rejected outright.
    CONSTRAINT uq_snapshot_entry_run_instrument
        UNIQUE (run_id, provider_instrument_id)
);

CREATE INDEX provider_instrument_master_snapshots_pointintime_idx
    ON provider_instrument_master_snapshots (provider, snapshot_date, provider_instrument_id);

CREATE INDEX provider_instrument_master_snapshots_run_idx
    ON provider_instrument_master_snapshots (run_id);
