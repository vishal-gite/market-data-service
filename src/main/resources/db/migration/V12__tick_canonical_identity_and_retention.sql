-- Phase 4: canonical instrument identity on persisted ticks + retention policy.
--
-- Problem being solved: `market_ticks` is keyed purely by the raw provider
-- `instrument_token` (Kite-specific). Per the Phase 1 canonical mapping work
-- (V11), the platform-wide stable identity for an instrument is
-- `canonical_instruments.canonical_instrument_id`, not any single provider's
-- token. This migration adds a nullable `canonical_instrument_id` column so
-- persisted ticks can be joined/queried by canonical identity across providers.
--
-- The column is intentionally NULLABLE and has NO foreign key constraint to
-- `canonical_instruments`:
--   - NULLABLE: a tick must never be dropped or rejected because the Phase 1
--     mapping resolver had a (transient) cache miss for its token at
--     persistence time (see CanonicalInstrumentIdResolver's fallback
--     discipline). Historical rows written before this migration are also
--     left NULL rather than backfilled -- see docs/S1_PHASE_4_PERSISTENCE.md
--     for the documented backfill gap and how to run one if ever required.
--   - NO FK: `market_ticks` is a high-volume hypertable on the tick-ingestion
--     hot path; an FK lookup/constraint-check on every batch insert would add
--     write-path latency and lock contention for a column that is, by design,
--     a best-effort enrichment rather than a hard relational invariant.
ALTER TABLE market_ticks
    ADD COLUMN IF NOT EXISTS canonical_instrument_id UUID;

-- Single supporting index (deliberately only one new index here -- the mandate
-- explicitly warns against excessive indexing/write amplification on a
-- high-volume hypertable). Supports canonical-identity-based range queries
-- (e.g. cross-provider reconciliation, feature-serving lookups by canonical
-- id) without forcing a sequential scan. Partial: only indexes rows that
-- actually carry a canonical id, keeping the index small while the mapping
-- coverage is still ramping up.
CREATE INDEX IF NOT EXISTS market_ticks_canonical_time_idx
    ON market_ticks (canonical_instrument_id, time DESC)
    WHERE canonical_instrument_id IS NOT NULL;

-- Retention policy: ticks are the highest-volume, shortest-useful-life table
-- in the schema (OHLC candles in market_candles_1m are the durable long-term
-- record). 90 days balances typical intraday-replay/backfill-debugging needs
-- against unbounded disk growth. add_retention_policy is idempotent-by-config
-- (TimescaleDB raises a notice, not an error, if a policy already exists for
-- the same interval), but guard it explicitly so repeated/out-of-order
-- Flyway runs across environments never fail the migration.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM timescaledb_information.jobs
        WHERE proc_name = 'policy_retention'
          AND hypertable_name = 'market_ticks'
    ) THEN
        PERFORM add_retention_policy('market_ticks', INTERVAL '90 days');
    END IF;
END $$;
