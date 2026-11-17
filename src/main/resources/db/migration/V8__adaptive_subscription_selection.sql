ALTER TABLE active_subscriptions
    ALTER COLUMN current_mode DROP NOT NULL,
    ADD COLUMN desired_mode VARCHAR(16),
    ADD COLUMN contract_identity TEXT,
    ADD COLUMN instrument_master_version UUID REFERENCES instrument_master_versions(version_id),
    ADD COLUMN underlying TEXT,
    ADD COLUMN expiry DATE,
    ADD COLUMN strike NUMERIC(18, 6),
    ADD COLUMN instrument_type VARCHAR(16),
    ADD COLUMN segment VARCHAR(32),
    ADD COLUMN lot_size INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN tick_size NUMERIC(18, 6),
    ADD COLUMN tier VARCHAR(32),
    ADD COLUMN last_data_observed_at TIMESTAMPTZ,
    ADD COLUMN last_exchange_timestamp TIMESTAMPTZ;

CREATE INDEX active_subscriptions_contract_identity_idx
    ON active_subscriptions (contract_identity);

CREATE INDEX active_subscriptions_master_version_idx
    ON active_subscriptions (instrument_master_version);

CREATE TABLE subscription_selection_runs (
    run_id UUID PRIMARY KEY,
    selected_at TIMESTAMPTZ NOT NULL,
    selection_mode VARCHAR(16) NOT NULL,
    instrument_master_version UUID REFERENCES instrument_master_versions(version_id),
    candidate_count INTEGER NOT NULL,
    selected_count INTEGER NOT NULL,
    rejected_count INTEGER NOT NULL,
    legacy_count INTEGER NOT NULL DEFAULT 0,
    legacy_only_count INTEGER NOT NULL DEFAULT 0,
    adaptive_only_count INTEGER NOT NULL DEFAULT 0,
    summary JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX subscription_selection_runs_time_idx
    ON subscription_selection_runs (selected_at DESC);

CREATE TABLE subscription_selection_decisions (
    decision_id BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES subscription_selection_runs(run_id),
    selected_at TIMESTAMPTZ NOT NULL,
    selection_mode VARCHAR(16) NOT NULL,
    contract_identity TEXT NOT NULL,
    instrument_token BIGINT,
    trading_symbol TEXT,
    exchange VARCHAR(16),
    instrument_master_version UUID REFERENCES instrument_master_versions(version_id),
    underlying TEXT,
    expiry DATE,
    strike NUMERIC(18, 6),
    option_type VARCHAR(8),
    instrument_type VARCHAR(16),
    segment VARCHAR(32),
    eligible BOOLEAN NOT NULL,
    selected BOOLEAN NOT NULL,
    reason TEXT,
    rejection_reason TEXT,
    market_regime VARCHAR(32),
    coverage_group TEXT,
    ranking_score DOUBLE PRECISION,
    tier VARCHAR(32),
    subscription_mode VARCHAR(16),
    priority INTEGER,
    owning_connection TEXT,
    observations JSONB NOT NULL
);

CREATE INDEX subscription_selection_decisions_run_idx
    ON subscription_selection_decisions (run_id, selected);

CREATE INDEX subscription_selection_decisions_identity_time_idx
    ON subscription_selection_decisions (contract_identity, selected_at DESC);

CREATE INDEX subscription_selection_decisions_token_time_idx
    ON subscription_selection_decisions (instrument_token, selected_at DESC)
    WHERE instrument_token IS NOT NULL;
