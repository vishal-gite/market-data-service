-- Phase 5.1: Dataset Processing Foundation — per-constituent (instrument/timeframe/date)
-- availability within a dataset revision.
--
-- availability_status distinguishes AVAILABLE from MISSING_RECOVERABLE from
-- UNAVAILABLE_PROVIDER_LIMITATION from UNKNOWN, generalizing the Phase 4.3
-- MissingDataEvaluationStatus discipline to the dataset level: never fabricate, and always
-- distinguish "evaluated and missing" from "not yet evaluated". See
-- docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md section 5 and
-- docs/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md Part 3.
--
-- The UNIQUE constraint is the dedup backstop: at most one row per
-- (revision, instrument, timeframe, trading_date). When two overlapping source contributions
-- target the same key, application code keeps the one from the most-recently-created
-- contributing job and records the other job's id in superseded_by_job_id purely for audit
-- visibility (see com.marketdata.historical.dataset.ConstituentDeduplicator) — it never
-- silently drops the fact that an overlap occurred.
--
-- Purely additive: no existing table is modified.
CREATE TABLE research_dataset_constituents (
    id                              BIGSERIAL NOT NULL PRIMARY KEY,
    research_dataset_revision_id    UUID NOT NULL REFERENCES research_dataset_revisions (id),
    instrument_token                BIGINT NOT NULL CHECK (instrument_token > 0),
    canonical_instrument_id         UUID NOT NULL,
    timeframe                       VARCHAR(8) NOT NULL,
    trading_date                    DATE NOT NULL,
    availability_status             VARCHAR(32) NOT NULL,
    source_job_id                   UUID REFERENCES historical_backfill_jobs (job_id),
    superseded_by_job_id            UUID,
    record_count                    INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT research_dataset_constituents_key
        UNIQUE (research_dataset_revision_id, instrument_token, timeframe, trading_date),
    CONSTRAINT research_dataset_constituents_availability_check
        CHECK (availability_status IN (
            'AVAILABLE', 'MISSING_RECOVERABLE', 'UNAVAILABLE_PROVIDER_LIMITATION', 'UNKNOWN'
        )),
    -- M1 fix: encode the documented nullability rule ("nullable for UNKNOWN/UNAVAILABLE rows",
    -- see the header comment) at the DB level rather than leaving it as an unenforced
    -- convention — an AVAILABLE or MISSING_RECOVERABLE row must be traceable to the job that
    -- produced/evaluated it; only UNKNOWN/UNAVAILABLE_PROVIDER_LIMITATION rows may omit it.
    CONSTRAINT research_dataset_constituents_source_job_required_check
        CHECK (
            (availability_status IN ('AVAILABLE', 'MISSING_RECOVERABLE') AND source_job_id IS NOT NULL)
            OR availability_status IN ('UNAVAILABLE_PROVIDER_LIMITATION', 'UNKNOWN')
        ),
    CONSTRAINT research_dataset_constituents_record_count_non_negative CHECK (record_count >= 0)
);

CREATE INDEX research_dataset_constituents_instrument_date_idx
    ON research_dataset_constituents (instrument_token, trading_date);
