-- Part 1 / Task 1.3: persist the actual historical provider that executed a backfill job,
-- captured once at job-submission time (BackfillTaskCoordinator#submitJob,
-- HistoricalMarketDataProvider#providerName()), rather than relying on
-- ApplicationProperties.Provider#historicalSelection() -- the currently-configured
-- provider -- when later building the job's dataset manifest. Without this column, an
-- already-completed job's manifest silently drifts to whatever provider happens to be
-- active in configuration at manifest-build time, which is wrong if the historical
-- provider selection has since changed (DatasetManifestService previously called
-- `properties.provider().historicalSelection()` directly -- see docs/11-knowledge-base
-- /KNOWN_ISSUES.md and the Part 1 remediation mandate, Task 1.3).
--
-- NULLABLE, no backfill of historical rows: there is no durable record of which provider
-- actually executed a job created before this migration (the old code path never
-- persisted it), so pre-existing jobs are left NULL rather than guessing. New jobs
-- (BackfillTaskCoordinator#submitJob) always populate it going forward.
ALTER TABLE historical_backfill_jobs
    ADD COLUMN IF NOT EXISTS provider VARCHAR(32);
