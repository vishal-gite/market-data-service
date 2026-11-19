-- Phase 1: canonical instrument identity + versioned provider mapping.
--
-- Problem being solved: `exchange_instruments`/`derivative_contracts` (V3) and the
-- Dhan-specific `dhan_historical_instrument_mappings` (V10) are both keyed by the
-- Kite `instrument_token`, i.e. Kite's token IS the de facto canonical identity.
-- That does not generalize to Dhan/Angel One, who have their own, differently
-- shaped, provider-native identifiers for the exact same underlying instrument.
-- This migration introduces a provider-agnostic `canonical_instruments` table and
-- a versioned `provider_instrument_mappings` table so any provider's native
-- identifier resolves, via an explicit mapping row, to one stable canonical id.

CREATE TABLE canonical_instruments (
    canonical_instrument_id UUID NOT NULL PRIMARY KEY,
    instrument_class VARCHAR(16) NOT NULL,
    underlying VARCHAR(64),
    expiry_date DATE,
    strike_price NUMERIC(18, 6),
    option_type VARCHAR(2),
    exchange VARCHAR(16) NOT NULL,
    segment VARCHAR(16) NOT NULL,
    lot_size INTEGER NOT NULL,
    tick_size NUMERIC(18, 6) NOT NULL,
    trading_symbol VARCHAR(64) NOT NULL,
    status VARCHAR(16) NOT NULL,
    contract_valid_from DATE,
    contract_valid_to DATE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_canonical_instrument_class
        CHECK (instrument_class IN ('INDEX', 'EQUITY', 'FUTURE', 'OPTION')),
    CONSTRAINT ck_canonical_option_type
        CHECK (option_type IS NULL OR option_type IN ('CE', 'PE')),
    CONSTRAINT ck_canonical_status
        CHECK (status IN ('ACTIVE', 'INACTIVE', 'DELISTED')),
    CONSTRAINT ck_canonical_lot_size CHECK (lot_size > 0),
    CONSTRAINT ck_canonical_tick_size CHECK (tick_size > 0),
    -- Options/futures must carry their defining derivative attributes; equities
    -- and indices must not — same shape of invariant as V10's
    -- ck_dhan_identity_contract, generalized across providers.
    CONSTRAINT ck_canonical_contract_shape
        CHECK (
            (instrument_class = 'OPTION' AND expiry_date IS NOT NULL
                AND strike_price IS NOT NULL AND option_type IS NOT NULL)
            OR (instrument_class = 'FUTURE' AND expiry_date IS NOT NULL
                AND strike_price IS NULL AND option_type IS NULL)
            OR (instrument_class IN ('INDEX', 'EQUITY')
                AND expiry_date IS NULL AND strike_price IS NULL AND option_type IS NULL)
        )
);

CREATE INDEX canonical_instruments_lookup_idx
    ON canonical_instruments (exchange, segment, underlying, expiry_date, strike_price, option_type);

-- Versioned provider -> canonical mapping. A mapping row is never deleted or
-- overwritten: superseding/revoking a mapping sets `effective_to` and
-- `mapping_status`, and a brand new row (with a higher `mapping_version`) is
-- inserted if/when the token is remapped. This preserves a full, queryable
-- history, satisfying "mapping versions are persisted and recoverable".
CREATE TABLE provider_instrument_mappings (
    id BIGSERIAL PRIMARY KEY,
    provider VARCHAR(16) NOT NULL,
    provider_instrument_id VARCHAR(64) NOT NULL,
    canonical_instrument_id UUID REFERENCES canonical_instruments (canonical_instrument_id),
    exchange VARCHAR(16) NOT NULL,
    segment VARCHAR(16) NOT NULL,
    mapping_version BIGINT NOT NULL,
    effective_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    effective_to TIMESTAMPTZ,
    mapping_source VARCHAR(32) NOT NULL,
    mapping_status VARCHAR(16) NOT NULL,
    validation_status VARCHAR(24) NOT NULL,
    -- Populated only when validation_status = 'INVALID': a human-readable audit
    -- trail of why the structural validation failed. Never consulted by the
    -- resolution path; purely for operator diagnosis of quarantined mappings.
    validation_violations TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_provider_mapping_provider
        CHECK (provider IN ('KITE', 'DHAN', 'ANGEL_ONE')),
    CONSTRAINT ck_provider_mapping_source
        CHECK (mapping_source IN ('INSTRUMENT_MASTER_SYNC', 'MANUAL_OVERRIDE', 'PROVIDER_API')),
    CONSTRAINT ck_provider_mapping_status
        CHECK (mapping_status IN ('ACTIVE', 'SUPERSEDED', 'EXPIRED', 'REVOKED')),
    CONSTRAINT ck_provider_mapping_validation_status
        CHECK (validation_status IN ('VALID', 'INVALID', 'PENDING_VALIDATION')),
    -- A structurally invalid registration is still persisted for audit (mandate:
    -- "unknown instruments are rejected or quarantined"), but since an invalid
    -- canonical_instruments row is never created, it has no canonical id to point
    -- at. Only a VALID mapping is required to reference a real canonical instrument.
    CONSTRAINT ck_provider_mapping_canonical_required_when_valid
        CHECK (validation_status != 'VALID' OR canonical_instrument_id IS NOT NULL),
    CONSTRAINT uq_provider_mapping_version
        UNIQUE (provider, provider_instrument_id, mapping_version)
);

-- Only one currently-active (effective_to IS NULL) mapping row may exist per
-- provider+token at a time: this is what makes "an expired or invalid mapping
-- must not silently resolve to a different instrument" enforceable at the
-- database level, not just in application code.
CREATE UNIQUE INDEX uq_provider_mapping_active
    ON provider_instrument_mappings (provider, provider_instrument_id)
    WHERE effective_to IS NULL;

CREATE INDEX provider_instrument_mappings_canonical_idx
    ON provider_instrument_mappings (canonical_instrument_id);

CREATE INDEX provider_instrument_mappings_lookup_idx
    ON provider_instrument_mappings (provider, provider_instrument_id, effective_from, effective_to);

-- Global monotonic mapping-sync log. Every mutating mapping registration
-- (new mapping, new version, revocation) appends exactly one row here, tagged
-- with its own monotonically increasing `sync_version` (the BIGSERIAL id is the
-- version number itself). The Java<->Rust sync protocol uses this as:
--   - a full snapshot = "every row with sync_version <= current max that is
--     still ACTIVE", built by joining back to the current active mapping rows.
--   - a delta since base_version = "every row with sync_version > base_version",
--     read directly from this table with no join needed.
-- This table is intentionally append-only and is never updated or deleted from,
-- so Rust's `base_version` comparisons are always meaningful irrespective of how
-- much history has accumulated.
CREATE TABLE mapping_sync_log (
    sync_version BIGSERIAL PRIMARY KEY,
    provider VARCHAR(16) NOT NULL,
    provider_instrument_id VARCHAR(64) NOT NULL,
    canonical_instrument_id UUID,
    entry_status VARCHAR(16) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_mapping_sync_log_provider
        CHECK (provider IN ('KITE', 'DHAN', 'ANGEL_ONE')),
    CONSTRAINT ck_mapping_sync_log_entry_status
        CHECK (entry_status IN ('ACTIVE', 'REVOKED')),
    CONSTRAINT ck_mapping_sync_log_canonical_required_when_active
        CHECK (entry_status = 'REVOKED' OR canonical_instrument_id IS NOT NULL)
);
