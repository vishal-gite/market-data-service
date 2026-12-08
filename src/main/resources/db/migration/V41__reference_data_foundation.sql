-- Service 1 Batch 5 (Tasks 2.6-2.12): financial reference data foundation.
--
-- Adds durable, point-in-time-correct storage for:
--   - Task 2.6:  explicit reference-index catalog (India VIX, NIFTY 50, NIFTY BANK, ...)
--   - Task 2.7:  risk-free interest rate observations (91-day T-Bill yield etc.)
--   - Task 2.8:  effective-dated instrument contract specification history
--   - Task 2.11: corporate action reference data (dividends, splits, bonus, rights)
--   - Task 2.12: point-in-time index constituent membership and weights
--
-- All tables are additive and independent of existing candle/archival schema. None of
-- them are written to from the live tick ingestion hot path.

-- ---------------------------------------------------------------------------
-- Task 2.6: reference-index catalog.
--
-- Does not duplicate canonical_instruments identity; it only tags which already
-- canonically-registered instruments are market *reference* indices (as opposed to
-- tradable underlyings), so Service 2/3 can discover them deterministically instead of
-- guessing from trading symbol text.
-- ---------------------------------------------------------------------------
CREATE TABLE reference_index_catalog (
    canonical_instrument_id UUID NOT NULL PRIMARY KEY
        REFERENCES canonical_instruments (canonical_instrument_id),
    reference_code VARCHAR(32) NOT NULL,
    reference_category VARCHAR(32) NOT NULL,
    description TEXT,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_reference_index_catalog_code UNIQUE (reference_code),
    CONSTRAINT ck_reference_index_catalog_category
        CHECK (reference_category IN ('VOLATILITY_INDEX', 'BENCHMARK_INDEX'))
);

-- ---------------------------------------------------------------------------
-- Task 2.7: point-in-time risk-free interest rate reference observations.
--
-- `availability_timestamp` is the conservative "known available as of" instant used by
-- point-in-time lookups; it is NEVER assumed to be the start of `observation_date` (a
-- rate published mid-day must not be treated as available since midnight).
-- `publication_timestamp` is the source's own stated publication time when known, and may
-- be NULL when only a publication date (not a precise time) is available from the source.
-- ---------------------------------------------------------------------------
CREATE TABLE risk_free_rate_observations (
    id BIGSERIAL PRIMARY KEY,
    series_id VARCHAR(64) NOT NULL,
    source_organization VARCHAR(64) NOT NULL,
    source_series_id VARCHAR(64) NOT NULL,
    currency VARCHAR(8) NOT NULL,
    rate_category VARCHAR(32) NOT NULL,
    tenor VARCHAR(16) NOT NULL,
    observation_date DATE NOT NULL,
    effective_date DATE NOT NULL,
    publication_timestamp TIMESTAMPTZ,
    availability_timestamp TIMESTAMPTZ NOT NULL,
    observed_rate NUMERIC(12, 6) NOT NULL,
    rate_units VARCHAR(24) NOT NULL,
    quoting_convention VARCHAR(32) NOT NULL,
    source_reference TEXT,
    retrieval_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revision INTEGER NOT NULL DEFAULT 1,
    validation_status VARCHAR(16) NOT NULL DEFAULT 'UNVERIFIED',
    availability_status VARCHAR(16) NOT NULL DEFAULT 'AVAILABLE',
    source_lineage VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_rfr_rate_category
        CHECK (rate_category IN ('TBILL_YIELD', 'REPO_RATE', 'OVERNIGHT_RATE', 'DEPOSIT_RATE', 'OTHER')),
    CONSTRAINT ck_rfr_validation_status CHECK (validation_status IN ('VALID', 'INVALID', 'UNVERIFIED')),
    CONSTRAINT ck_rfr_availability_status CHECK (availability_status IN ('AVAILABLE', 'STALE', 'UNAVAILABLE')),
    CONSTRAINT uq_rfr_series_obsdate_revision UNIQUE (series_id, observation_date, revision)
);

CREATE INDEX risk_free_rate_observations_pointintime_idx
    ON risk_free_rate_observations (series_id, availability_timestamp, observation_date DESC);

-- ---------------------------------------------------------------------------
-- Task 2.8: effective-dated instrument contract specification history.
--
-- A new row is only appended when at least one tracked attribute actually changed versus
-- the currently-open version for (canonical_instrument_id, provider) -- repeated identical
-- synchronization is a no-op (see InstrumentContractSpecHistoryRepository.appendIfChanged).
-- `effective_from` records when the system first OBSERVED the specification to be in
-- effect (via provider instrument-master sync), not a confirmed official change date --
-- `source_publication_at` remains NULL whenever the official effective date is unknown, so
-- callers can distinguish "validity window" from "information availability time".
-- ---------------------------------------------------------------------------
CREATE TABLE instrument_contract_spec_versions (
    id BIGSERIAL PRIMARY KEY,
    canonical_instrument_id UUID NOT NULL REFERENCES canonical_instruments (canonical_instrument_id),
    provider VARCHAR(16) NOT NULL,
    provider_instrument_id VARCHAR(64) NOT NULL,
    lot_size INTEGER,
    tick_size NUMERIC(18, 6),
    contract_multiplier NUMERIC(18, 6),
    trading_status VARCHAR(16) NOT NULL DEFAULT 'UNKNOWN',
    listing_date DATE,
    delisting_date DATE,
    currency VARCHAR(8) NOT NULL DEFAULT 'INR',
    effective_from TIMESTAMPTZ NOT NULL,
    effective_to TIMESTAMPTZ,
    source_observed_at TIMESTAMPTZ NOT NULL,
    source_publication_at TIMESTAMPTZ,
    source_lineage VARCHAR(32) NOT NULL,
    record_version INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_contract_spec_provider CHECK (provider IN ('KITE', 'DHAN', 'ANGEL_ONE')),
    CONSTRAINT ck_contract_spec_trading_status
        CHECK (trading_status IN ('ACTIVE', 'SUSPENDED', 'DELISTED', 'UNKNOWN')),
    CONSTRAINT uq_contract_spec_effective_from UNIQUE (canonical_instrument_id, provider, effective_from)
);

CREATE INDEX instrument_contract_spec_versions_lookup_idx
    ON instrument_contract_spec_versions (canonical_instrument_id, provider, effective_from DESC);

-- ---------------------------------------------------------------------------
-- Task 2.11: corporate action reference data.
-- ---------------------------------------------------------------------------
CREATE TABLE corporate_actions (
    id BIGSERIAL PRIMARY KEY,
    canonical_instrument_id UUID NOT NULL REFERENCES canonical_instruments (canonical_instrument_id),
    action_type VARCHAR(16) NOT NULL,
    announcement_timestamp TIMESTAMPTZ,
    source_publication_timestamp TIMESTAMPTZ NOT NULL,
    ex_date DATE,
    record_date DATE,
    payment_date DATE,
    effective_date DATE,
    dividend_amount NUMERIC(18, 6),
    dividend_currency VARCHAR(8),
    ratio_numerator INTEGER,
    ratio_denominator INTEGER,
    source_organization VARCHAR(64) NOT NULL,
    source_reference TEXT,
    revision INTEGER NOT NULL DEFAULT 1,
    cancellation_status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
    retrieval_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    validation_status VARCHAR(16) NOT NULL DEFAULT 'UNVERIFIED',
    source_lineage VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_corp_action_type
        CHECK (action_type IN ('CASH_DIVIDEND', 'STOCK_SPLIT', 'BONUS_ISSUE', 'RIGHTS_ISSUE', 'OTHER')),
    CONSTRAINT ck_corp_action_cancellation CHECK (cancellation_status IN ('ACTIVE', 'REVISED', 'CANCELLED')),
    CONSTRAINT ck_corp_action_validation CHECK (validation_status IN ('VALID', 'INVALID', 'UNVERIFIED')),
    CONSTRAINT uq_corp_action_identity UNIQUE (canonical_instrument_id, action_type, ex_date, revision)
);

CREATE INDEX corporate_actions_lookup_idx
    ON corporate_actions (canonical_instrument_id, ex_date, source_publication_timestamp);

-- ---------------------------------------------------------------------------
-- Task 2.12: point-in-time index constituent membership and weights.
--
-- Membership and weight are deliberately separate tables: an index's membership list and
-- its per-constituent weight observations do not share an effective-date granularity or
-- update frequency (NSE typically rebalances membership quarterly but may publish weights
-- more often), and conflating them would make a membership-only update appear to silently
-- carry forward a stale weight.
-- ---------------------------------------------------------------------------
CREATE TABLE index_constituent_membership (
    id BIGSERIAL PRIMARY KEY,
    index_code VARCHAR(32) NOT NULL,
    constituent_canonical_instrument_id UUID NOT NULL REFERENCES canonical_instruments (canonical_instrument_id),
    constituent_symbol VARCHAR(64) NOT NULL,
    effective_from DATE NOT NULL,
    effective_to DATE,
    announcement_timestamp TIMESTAMPTZ,
    membership_observed_at TIMESTAMPTZ NOT NULL,
    source_organization VARCHAR(64) NOT NULL,
    source_reference TEXT,
    ingestion_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revision INTEGER NOT NULL DEFAULT 1,
    validation_status VARCHAR(16) NOT NULL DEFAULT 'UNVERIFIED',
    availability_status VARCHAR(16) NOT NULL DEFAULT 'AVAILABLE',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_index_membership_validation CHECK (validation_status IN ('VALID', 'INVALID', 'UNVERIFIED')),
    CONSTRAINT ck_index_membership_availability CHECK (availability_status IN ('AVAILABLE', 'UNAVAILABLE')),
    CONSTRAINT uq_index_membership_identity UNIQUE (index_code, constituent_canonical_instrument_id, effective_from)
);

CREATE INDEX index_constituent_membership_lookup_idx
    ON index_constituent_membership (index_code, effective_from DESC, effective_to);

CREATE TABLE index_constituent_weights (
    id BIGSERIAL PRIMARY KEY,
    index_code VARCHAR(32) NOT NULL,
    constituent_canonical_instrument_id UUID NOT NULL REFERENCES canonical_instruments (canonical_instrument_id),
    weight_observation_date DATE NOT NULL,
    weight_percent NUMERIC(9, 6) NOT NULL,
    source_organization VARCHAR(64) NOT NULL,
    source_reference TEXT,
    ingestion_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revision INTEGER NOT NULL DEFAULT 1,
    validation_status VARCHAR(16) NOT NULL DEFAULT 'UNVERIFIED',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ck_index_weight_validation CHECK (validation_status IN ('VALID', 'INVALID', 'UNVERIFIED')),
    CONSTRAINT uq_index_weight_identity
        UNIQUE (index_code, constituent_canonical_instrument_id, weight_observation_date, revision)
);

CREATE INDEX index_constituent_weights_lookup_idx
    ON index_constituent_weights (index_code, constituent_canonical_instrument_id, weight_observation_date DESC);
