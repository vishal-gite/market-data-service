CREATE TABLE auth_session_tokens (
    id UUID PRIMARY KEY,
    provider VARCHAR(32) NOT NULL,
    api_key TEXT NOT NULL,
    encrypted_access_token TEXT NOT NULL,
    encrypted_public_token TEXT,
    user_id TEXT,
    user_name TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    status VARCHAR(32) NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX auth_session_provider_active_created_idx
    ON auth_session_tokens (provider, created_at DESC)
    WHERE is_active = TRUE;

CREATE TABLE active_subscriptions (
    id UUID NOT NULL UNIQUE,
    instrument_token BIGINT PRIMARY KEY CHECK (instrument_token > 0),
    trading_symbol TEXT NOT NULL,
    exchange VARCHAR(16) NOT NULL,
    current_mode VARCHAR(16) NOT NULL,
    status VARCHAR(32) NOT NULL,
    priority INTEGER NOT NULL,
    allocated_connection_id TEXT,
    source_tag TEXT,
    subscribed_at TIMESTAMPTZ NOT NULL,
    last_updated_at TIMESTAMPTZ NOT NULL,
    failure_reason TEXT
);

CREATE INDEX active_subscriptions_status_priority_idx
    ON active_subscriptions (status, priority DESC);

ALTER TABLE special_trading_sessions
    ALTER COLUMN pre_open_start DROP NOT NULL,
    ALTER COLUMN reason DROP NOT NULL;
