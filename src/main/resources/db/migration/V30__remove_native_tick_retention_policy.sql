-- Tick/depth retention safety fix (mandate: "never fabricate, silently default, or silently
-- reclassify market data"; retention/maintenance acceptance criteria require archival
-- verification before any destructive chunk drop).
--
-- Problem: V12 registered TimescaleDB's *native* `add_retention_policy('market_ticks',
-- INTERVAL '90 days')`. That background job runs entirely inside TimescaleDB's own job
-- scheduler, independent of this application. It drops chunks purely by age and has no
-- awareness of `archive_manifests`/cold-storage archival status at all.
--
-- `HypertableLifecycleScheduler` (added after V12) implements the actual safety-gated
-- retention path required by this platform: it only drops `market_ticks` chunks after
-- confirming a VERIFIED remote archive manifest exists for the cutoff date, and the whole
-- drop step is off by default behind `marketdata.archive.enable-chunk-drop`. That
-- application-level gate provides zero protection against the native policy from V12,
-- which keeps running regardless and will silently drop tick chunks older than 90 days
-- even when remote archival has never completed or verification failed (e.g. Garage
-- unavailable, upload failures, archival disabled in an environment). That is exactly the
-- "silently destroy market data without regard to archival completeness" failure mode this
-- platform must never allow.
--
-- Fix: remove the native, ungated retention policy. All destructive `market_ticks` chunk
-- retention is now exclusively performed by the archival-verified, explicitly-opt-in
-- `HypertableLifecycleScheduler` path. remove_retention_policy is a no-op (raises a notice,
-- not an error) if no such policy is registered, so this migration is safe to apply
-- regardless of which environments actually had the V12 policy take effect.
--
-- Guarded with `to_regclass('timescaledb_information.jobs') IS NOT NULL` so this migration
-- is also a safe no-op on a Postgres engine without the TimescaleDB extension loaded at all
-- (the `timescaledb_information.jobs` catalog view itself would not exist). The guarded
-- query runs via dynamic `EXECUTE` rather than a static PL/pgSQL statement: Postgres plans
-- static SQL referencing `timescaledb_information.jobs` at parse time regardless of any
-- runtime IF/short-circuit, so a non-dynamic reference still fails with "relation does not
-- exist" on an engine without the extension even when properly guarded -- this is exactly
-- the embedded-Postgres test harness several Postgres-backed unit tests use (see e.g.
-- DatasetProcessingFoundationPostgresTest/CandleCorrectionOutboxPostgresTest), which
-- deliberately runs the real Flyway migrations without the TimescaleDB extension.
DO $$
DECLARE
    policy_exists boolean;
BEGIN
    IF to_regclass('timescaledb_information.jobs') IS NOT NULL THEN
        EXECUTE '
            SELECT EXISTS (
                SELECT 1
                FROM timescaledb_information.jobs
                WHERE proc_name = ''policy_retention''
                  AND hypertable_name = ''market_ticks''
            )' INTO policy_exists;
        IF policy_exists THEN
            PERFORM remove_retention_policy('market_ticks', if_exists => true);
        END IF;
    END IF;
END $$;
