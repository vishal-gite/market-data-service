-- Phase 5.2 remediation (rem-4.1): durable transactional outbox for candle
-- correction publication.
--
-- Problem being closed: CandleCorrectionPublishingListener previously published to
-- Kafka (and triggered data-lake archival) as a fire-and-forget AFTER_COMMIT side
-- effect. A process crash strictly between the correction's DB commit and that
-- listener's publish attempt silently lost the correction event -- the listener
-- never ran, so there was nothing left to retry. This table makes "intent to
-- publish" durable in the SAME transaction as the correction write itself
-- (CandleCorrectionEngine inserts a row here before its @Transactional method
-- returns), so a crash either commits both together or neither.
--
-- `correction_id` (shared with `candle_corrections.correction_id`, see V8) is the
-- stable identity carried through to the published Kafka event and the archive
-- publish, giving every downstream consumer a correctionId-keyed idempotency key
-- for duplicate-safe (at-least-once) delivery -- this table guarantees the publish
-- attempt is never silently skipped, not exactly-once Kafka delivery (which would
-- require a distributed transaction spanning Postgres and Kafka; out of scope).
CREATE TABLE candle_correction_outbox (
    correction_id UUID NOT NULL PRIMARY KEY,
    instrument_token BIGINT NOT NULL,
    bucket_start_time TIMESTAMPTZ NOT NULL,
    timeframe TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DISPATCHING', 'PUBLISHED', 'FAILED')),
    attempt_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_attempt_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ
);

-- Scheduled dispatcher sweep: only ever scans not-yet-published rows, oldest first.
CREATE INDEX candle_correction_outbox_pending_idx
    ON candle_correction_outbox (created_at)
    WHERE status IN ('PENDING', 'DISPATCHING');
