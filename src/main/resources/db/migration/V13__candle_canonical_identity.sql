-- Phase 3 (R6): canonical instrument identity on the durable 1-minute candle
-- table.
--
-- Problem being solved: V12 added `canonical_instrument_id` to `market_ticks`
-- (the short-retention, 90-day hot table), but `market_candles_1m` -- the
-- durable, long-term OHLCV record that both live aggregation and historical
-- backfill write into -- never got the same column. That is a structural
-- inconsistency between the live-tick and historical-candle identity models
-- (Pre-Phase-3 audit finding R6): long-term candle queries cannot join back
-- to canonical identity without a secondary resolution step.
--
-- Design mirrors V12 exactly:
--   - NULLABLE, NO FK: a candle must never be dropped or rejected because the
--     mapping resolver had a (transient) cache miss, or because no mapping is
--     registered yet for the provider/token at persistence time. Historical
--     rows are backfilled below only when the mapping is unambiguous (see
--     below); rows with no resolvable mapping are left NULL, never fabricated.
--   - Single supporting partial index, to avoid unnecessary write
--     amplification on a hypertable.
ALTER TABLE market_candles_1m
    ADD COLUMN IF NOT EXISTS canonical_instrument_id UUID;

CREATE INDEX IF NOT EXISTS market_candles_1m_canonical_bucket_idx
    ON market_candles_1m (canonical_instrument_id, bucket DESC)
    WHERE canonical_instrument_id IS NOT NULL;

-- One-time backfill of pre-existing rows written before this migration.
--
-- For every (bucket, instrument_token) pair, we look up
-- `provider_instrument_mappings` for the provider that produced the row
-- (Kite for LIVE rows -- the only provider that is live today per Phase 2
-- scope; `source_provider` itself for HISTORICAL rows, e.g. 'DHAN'), filtering
-- to non-revoked, structurally-valid mappings whose
-- [effective_from, effective_to) window actually covers the candle's bucket
-- time. This is the same point-in-time ("asOf") semantics as the R5 fix to
-- `CanonicalInstrumentMappingServiceImpl#resolveCanonicalId`.
--
-- "Unambiguous" is enforced by requiring exactly one DISTINCT matching
-- canonical_instrument_id: if zero mappings match, or more than one distinct
-- canonical id matches (a data inconsistency), the CASE below yields NULL and
-- the row is left unresolved rather than guessing. This is intentionally a
-- plain correlated subquery (not a batch join) because this is a one-time,
-- additive backfill of already-small tables in most deployments; it only
-- touches rows that do not yet have a canonical id.
UPDATE market_candles_1m c
SET canonical_instrument_id = (
    -- NOTE: PostgreSQL has no built-in MIN/MAX aggregate for the `uuid` type
    -- (unlike most other scalar types), so the representative value is
    -- selected via a text-cast MIN instead. This is safe specifically because
    -- the surrounding CASE already guarantees COUNT(DISTINCT ...) = 1 here:
    -- every non-null candidate value is identical, so any arbitrary
    -- representative (not necessarily the "smallest" UUID) is correct.
    SELECT CASE WHEN COUNT(DISTINCT pim.canonical_instrument_id) = 1
                THEN MIN(pim.canonical_instrument_id::text)::uuid
                ELSE NULL END
    FROM provider_instrument_mappings pim
    WHERE pim.provider = CASE WHEN c.data_source = 'LIVE' THEN 'KITE' ELSE UPPER(c.source_provider) END
      AND pim.provider_instrument_id = c.instrument_token::text
      AND pim.validation_status = 'VALID'
      AND pim.mapping_status <> 'REVOKED'
      AND c.bucket >= pim.effective_from
      AND (pim.effective_to IS NULL OR c.bucket < pim.effective_to)
)
WHERE c.canonical_instrument_id IS NULL
  AND c.data_source IN ('LIVE', 'HISTORICAL')
  AND (c.data_source = 'LIVE' OR c.source_provider IN ('KITE', 'DHAN', 'ANGEL_ONE'));
