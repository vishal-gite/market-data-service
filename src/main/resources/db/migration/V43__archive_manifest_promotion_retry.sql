-- Part 5 (Prompt 5 of 5) / B3: bounded retry and concurrency-safe claiming for remote archive
-- promotion. Before this migration, a FAILED manifest (e.g. a transient Garage/S3 outage) was
-- permanently excluded from findPendingRemotePromotion() with no retry path at all, and nothing
-- prevented two concurrent scheduler runs from selecting and promoting the same manifest twice.
--
-- promotion_attempts / last_attempt_at are additive, backward-compatible columns: existing rows
-- default to 0 / NULL, which the new claim query treats as "never attempted", exactly matching
-- prior behaviour for already-LOCAL_STAGED/IN_PROGRESS manifests.
ALTER TABLE archive_manifests
    ADD COLUMN promotion_attempts INT NOT NULL DEFAULT 0,
    ADD COLUMN last_attempt_at TIMESTAMPTZ;
