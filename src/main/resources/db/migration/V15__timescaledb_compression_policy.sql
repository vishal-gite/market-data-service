-- Phase 3 Task 5.1 (Risk R11): TimescaleDB compression is DECLARED as a table
-- property on market_ticks/market_candles_1m (see V2__market_candles.sql) but
-- no scheduled compression *policy* (add_compression_policy) was ever added,
-- so compression never actually executes in steady-state operation -- the
-- storage-growth assumptions in Phase 1/2's performance model were optimistic
-- if relied upon. See docs/service-1-audit/ARCHITECTURAL_GAPS_AND_RISK_REGISTER.md R11.
--
-- Compress-after intervals are chosen to only compress chunks that are no
-- longer being actively written/updated:
--   - market_ticks: compressed after 7 days. Ticks are the highest-volume,
--     shortest-useful-life table (90-day retention per V12); 7 days leaves
--     an ample uncompressed window for any live candle-correction/replay
--     logic that still touches recent raw ticks, while compressing the bulk
--     of the 90-day retained window.
--   - market_candles_1m: compressed after 30 days. Candles are the durable
--     long-term record (no retention policy), and corrections
--     (candle_corrections) are expected against recent data; 30 days is a
--     conservative buffer before a bucket is treated as cold/append-only.
--
-- Guarded the same way V12's add_retention_policy call is guarded: these
-- calls are idempotent-by-config in TimescaleDB (a repeat call for the same
-- interval raises a notice, not an error), but the explicit existence check
-- keeps repeated/out-of-order Flyway runs across environments safe.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM timescaledb_information.jobs
        WHERE proc_name = 'policy_compression'
          AND hypertable_name = 'market_ticks'
    ) THEN
        PERFORM add_compression_policy('market_ticks', INTERVAL '7 days');
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM timescaledb_information.jobs
        WHERE proc_name = 'policy_compression'
          AND hypertable_name = 'market_candles_1m'
    ) THEN
        PERFORM add_compression_policy('market_candles_1m', INTERVAL '30 days');
    END IF;
END $$;
