-- Phase 5.1: Dataset Processing Foundation — stale-partition ledger for correction reprocessing.
--
-- Stable identity is (instrument_token, trading_date, timeframe) — deliberately NOT
-- marked_stale_at, because a timestamp cannot serve as a logical identity (two corrections to
-- the same candle would be indistinguishable or collide depending on clock resolution, and
-- idempotent re-marking would be impossible to detect). See
-- docs/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md Part 2, section 2.1.
--
-- The correction-reconciliation consumer (Phase 5.3, not implemented yet) upserts on this
-- primary key; this migration only establishes the schema the Phase 5.1
-- StaleCandlePartitionService operates against.
--
-- `generation` is a monotonically increasing watermark bumped every time a *genuinely new*
-- correction event is recorded (see `last_correction_event_id` below), independent of status —
-- including while REPROCESSING. `claimed_generation` is the generation value a reprocessing job
-- captured when it claimed the row (PENDING_REPROCESS -> REPROCESSING); completion may only mark
-- RECONCILED if `generation` still equals `claimed_generation`, i.e. no newer correction arrived
-- after the job's snapshot was taken. `last_correction_event_id` is the stable idempotency key of
-- the most recently applied correction event, used to distinguish an at-least-once Kafka
-- redelivery of the *same* correction (a true no-op) from a *distinct* new correction landing on
-- the same partition (which must always advance `generation`, even mid-reprocess). See
-- docs/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md Part 2, section 2.1-2.2.
--
-- Purely additive: no existing table is modified.
CREATE TABLE stale_candle_partitions (
    instrument_token          BIGINT NOT NULL CHECK (instrument_token > 0),
    trading_date              DATE NOT NULL,
    timeframe                 VARCHAR(8) NOT NULL,
    first_marked_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_marked_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    correction_count          INTEGER NOT NULL DEFAULT 1,
    status                    VARCHAR(32) NOT NULL DEFAULT 'PENDING_REPROCESS',
    generation                BIGINT NOT NULL DEFAULT 1,
    claimed_generation        BIGINT,
    last_correction_event_id  VARCHAR(128),
    reconciled_at             TIMESTAMPTZ,
    reconciled_by_job_id      UUID REFERENCES dataset_processing_jobs (id),
    PRIMARY KEY (instrument_token, trading_date, timeframe),
    CONSTRAINT stale_candle_partitions_status_check
        CHECK (status IN ('PENDING_REPROCESS', 'REPROCESSING', 'RECONCILED')),
    CONSTRAINT stale_candle_partitions_correction_count_positive CHECK (correction_count > 0),
    CONSTRAINT stale_candle_partitions_generation_positive CHECK (generation > 0)
);

CREATE INDEX stale_candle_partitions_status_idx ON stale_candle_partitions (status);
