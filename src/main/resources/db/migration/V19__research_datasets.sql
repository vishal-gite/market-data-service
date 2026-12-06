-- Phase 5.1: Dataset Processing Foundation — research dataset scope identity.
--
-- A "research dataset" is a durable SCOPE (instrument selection + timeframe set + provider
-- scope), independent of any single generation run. It does NOT carry data content or a date
-- range itself (date range grows over time within the same scope) — see
-- docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md section 2.
--
-- dataset_key is a deterministic identity derived from (instrument_scope, timeframe_set,
-- provider_scope) so the same logical scope always resolves to the same row — see
-- com.marketdata.historical.dataset.DatasetKeyGenerator.
--
-- Purely additive: no existing table is modified.
CREATE TABLE research_datasets (
    id                      UUID NOT NULL PRIMARY KEY,
    dataset_key             VARCHAR(256) NOT NULL,
    instrument_scope        JSONB NOT NULL,
    timeframe_set           VARCHAR(64)[] NOT NULL,
    provider_scope          VARCHAR(32),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    latest_revision_number  INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT research_datasets_dataset_key_key UNIQUE (dataset_key),
    CONSTRAINT research_datasets_latest_revision_non_negative CHECK (latest_revision_number >= 0)
);

CREATE INDEX research_datasets_scope_idx ON research_datasets USING GIN (instrument_scope);
