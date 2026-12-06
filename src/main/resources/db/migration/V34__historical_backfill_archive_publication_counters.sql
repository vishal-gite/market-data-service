-- Task 1.6: separate "ingestion completion" (TimescaleDB chunk persistence) from
-- "dataset readiness" (DATASET_READY). Previously DatasetManifestEventFactory emitted
-- DATASET_READY purely from DatasetCompletenessStatus (chunk success/failure/pending counts),
-- with no evidence that the backfilled candles were ever actually published onto the Kafka
-- historical/archive topic that feeds the Phase 7 Flink -> Iceberg data-lake pipeline (that
-- publish is intentionally fire-and-forget per HistoricalArchiveEventPublisher's own Phase 7
-- mandate javadoc -- it must never synchronously block or fail the backfill job itself).
--
-- These counters let DatasetManifestService report what is actually known about archive
-- publication outcome at manifest-build time, without ever making the backfill job itself wait
-- on it:
--   archive_publish_attempted:   a send() to the archive topic was actually attempted (mapping
--                                 resolved, event constructed) for a persisted candle in this job.
--   archive_publish_confirmed:   the Kafka broker actually acknowledged that send.
--   archive_publish_unconfirmed: the send failed (whether or not the disk-spool fallback used by
--                                 HistoricalArchiveSpoolReplayEngine succeeded) -- not yet known
--                                 to have reached the archive topic.
--
-- This does NOT itself confirm the corresponding Iceberg table commit (that would require a new
-- Iceberg-side query capability correlating historical_backfill_jobs.job_id with the Iceberg
-- source_job_id column across potentially many Flink-archived rows, which does not exist yet --
-- see KI-41 in KNOWN_ISSUES.md). This is a genuine, explicitly-scoped improvement (Kafka
-- publish-confirmation awareness), not a claim of full Iceberg-commit verification.
--
-- Purely additive: no existing column, constraint or row is modified or deleted.
ALTER TABLE historical_backfill_jobs
    ADD COLUMN archive_publish_attempted BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN archive_publish_confirmed BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN archive_publish_unconfirmed BIGINT NOT NULL DEFAULT 0;
