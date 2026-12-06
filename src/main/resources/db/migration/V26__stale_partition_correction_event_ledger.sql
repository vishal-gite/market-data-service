-- rem-4.5: durable correction-event deduplication for stale_candle_partitions.
--
-- Prior design (V23) deduplicated a correction event only against the single most-recently
-- recorded `last_correction_event_id`. That correctly handles *consecutive* redelivery of the
-- same event (A, A) but silently fails for *non-consecutive* redelivery (A, B, A): once event B
-- is processed, `last_correction_event_id` becomes "B", so a re-delivered "A" looks distinct from
-- "B" and is incorrectly treated as a brand-new correction, double-counting it and spuriously
-- bumping `generation` a second time. This table makes the dedup durable and per-key against the
-- *entire* history of correction event ids seen for that partition, not just the latest one.
--
-- Deliberately keyed the same as stale_candle_partitions (not globally), so this is safe even if
-- correctionEventId generation conventions ever change; in practice ids are expected to already be
-- globally unique (e.g. the correction outbox's UUID correctionId).
--
-- Purely additive: no existing table/column is modified.
CREATE TABLE stale_candle_partition_correction_events (
    instrument_token     BIGINT NOT NULL,
    trading_date         DATE NOT NULL,
    timeframe            VARCHAR(8) NOT NULL,
    correction_event_id  VARCHAR(128) NOT NULL,
    received_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (instrument_token, trading_date, timeframe, correction_event_id)
);
