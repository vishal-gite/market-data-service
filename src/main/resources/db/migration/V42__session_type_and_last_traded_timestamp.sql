-- Batch 6 (Task 2.9 / Task 2.17): additive-only schema changes.
--
-- Both statements below are guarded by table-existence checks. Several Postgres-backed test
-- harnesses in this repository baseline Flyway at a version well past V1/V4 (where these tables
-- were originally created) and never materialize them, stubbing only the specific pre-baseline
-- tables each test actually needs. Without the guard, this migration would fail against those
-- baselined schemas even though they never had these tables (or this column) in the first place.
-- In any real deployment schema (which always starts from V1), both tables already exist and the
-- ALTER TABLE statements below execute exactly as before.

-- 1. Distinguish Muhurat-style special trading sessions (extended evening sessions, outside the
--    standard daytime schedule) from early-closure-style special sessions (a standard daytime
--    session that ends earlier than usual, e.g. a documented shortened trading day). Existing rows
--    are all Muhurat sessions curated by NseHolidayProvider, so the DEFAULT below is correct for
--    every pre-existing record and requires no backfill.
DO $$
BEGIN
    IF to_regclass('public.special_trading_sessions') IS NOT NULL THEN
        ALTER TABLE special_trading_sessions
            ADD COLUMN IF NOT EXISTS session_type VARCHAR(16) NOT NULL DEFAULT 'MUHURAT';
    END IF;
END $$;

-- 2. Preserve the provider-supplied last-traded timestamp distinctly from the exchange timestamp.
--    Previously the decoder collapsed both wire fields into a single exchange_timestamp value
--    (falling back to last-traded-time only when no exchange timestamp was present), discarding
--    the last-traded timestamp whenever a genuine exchange timestamp was also available. This
--    column is nullable: it is populated only when the provider actually supplies a last-traded
--    timestamp distinct from the exchange timestamp, never fabricated or backfilled for history.
DO $$
BEGIN
    IF to_regclass('public.market_ticks') IS NOT NULL THEN
        ALTER TABLE market_ticks
            ADD COLUMN IF NOT EXISTS last_traded_timestamp TIMESTAMPTZ;
    END IF;
END $$;
