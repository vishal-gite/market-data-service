# ER Diagrams — Service 1 (Market Broker Data Cluster, MBDC; formerly Market Data Service)

> Mermaid ER diagrams grounded strictly in the `FOREIGN KEY`/`REFERENCES` constraints found in the actual
> migration SQL under [`../../src/main/resources/db/migration`](../../src/main/resources/db/migration). Columns
> shown are abbreviated to the identity/FK-relevant subset; see [`DATA_DICTIONARY.md`](./DATA_DICTIONARY.md) for
> the complete column list of every table. Relationships drawn with a dashed line are **documented-but-not
> FK-enforced** associations (called out explicitly in each diagram's notes) — they are not invented, but they
> are not real database constraints either.

## 1. Instrument master & canonical identity

```mermaid
erDiagram
    instrument_master_versions ||--o{ exchange_instruments : "version_id"
    instrument_master_versions ||--o{ derivative_contracts : "version_id"
    exchange_instruments ||--o{ dhan_historical_instrument_mappings : "(instrument_token, version_id)"
    canonical_instruments ||--o{ provider_instrument_mappings : "canonical_instrument_id"
    instrument_master_versions ||--o{ active_subscriptions : "instrument_master_version"
    instrument_master_versions ||--o{ subscription_selection_runs : "instrument_master_version"
    instrument_master_versions ||--o{ subscription_selection_decisions : "instrument_master_version"
    subscription_selection_runs ||--o{ subscription_selection_decisions : "run_id"

    instrument_master_versions {
        uuid version_id PK
        bigserial version_number
        varchar status
    }
    exchange_instruments {
        bigint instrument_token PK
        uuid version_id PK, FK
        varchar trading_symbol
    }
    derivative_contracts {
        uuid version_id PK, FK
        bigint instrument_token PK
        text underlying
        date expiry_date
    }
    dhan_historical_instrument_mappings {
        bigint instrument_token PK, FK
        uuid version_id FK
        varchar security_id
    }
    canonical_instruments {
        uuid canonical_instrument_id PK
        varchar instrument_class
        varchar trading_symbol
    }
    provider_instrument_mappings {
        bigserial id PK
        varchar provider
        varchar provider_instrument_id
        uuid canonical_instrument_id FK
    }
    mapping_sync_log {
        bigserial sync_version PK
        varchar provider
        uuid canonical_instrument_id "no FK (append-only log)"
    }
    active_subscriptions {
        bigint instrument_token PK
        uuid instrument_master_version FK
    }
    subscription_selection_runs {
        uuid run_id PK
        uuid instrument_master_version FK
    }
    subscription_selection_decisions {
        bigserial decision_id PK
        uuid run_id FK
        uuid instrument_master_version FK
    }
```

**Notes:**
- `canonical_instruments`/`provider_instrument_mappings` (V11) is a provider-agnostic model that sits
  *alongside*, not on top of, the Kite-token-keyed `exchange_instruments`/`derivative_contracts` model (V1/V3) —
  there is no FK between the two instrument-identity worlds in the migrations; application code
  (`CanonicalInstrumentIdResolver`) bridges them.
- `mapping_sync_log` is intentionally append-only with **no FK** to `canonical_instruments`, per its own
  migration comment.
- `market_ticks.canonical_instrument_id` and `market_candles_1m.canonical_instrument_id` (shown in diagram 2)
  are deliberately **not** FK-linked to `canonical_instruments` — a documented hot-path trade-off, not an
  omission.

## 2. Ticks, candles & corrections

```mermaid
erDiagram
    historical_backfill_jobs ||--o{ historical_chunk_executions : "job_id"
    dataset_processing_jobs ||--o{ stale_candle_partitions : "reconciled_by_job_id"

    market_ticks {
        timestamptz time PK
        bigint instrument_token PK
        uuid tick_id PK
        uuid canonical_instrument_id "no FK (hot path)"
    }
    market_candles_1m {
        timestamptz bucket PK
        bigint instrument_token PK
        varchar timeframe PK
        varchar data_source
        uuid canonical_instrument_id "no FK (hot path)"
        int correction_sequence
    }
    candle_corrections {
        uuid id PK
        bigint instrument_token
        timestamptz bucket_start
    }
    candle_correction_outbox {
        uuid correction_id PK
        bigint instrument_token
        varchar status
    }
    stale_candle_partitions {
        bigint instrument_token PK
        date trading_date PK
        varchar timeframe PK
        uuid reconciled_by_job_id FK
        bigint generation
    }
    stale_candle_partition_correction_events {
        bigint instrument_token PK
        date trading_date PK
        varchar timeframe PK
        varchar correction_event_id PK
    }
    historical_backfill_jobs {
        uuid job_id PK
        bigint instrument_token
        varchar state
    }
    historical_chunk_executions {
        uuid chunk_id PK
        uuid job_id FK
    }
    archive_manifests {
        uuid manifest_id PK
        date trading_date
        varchar target_table "Iceberg table name"
        text storage_uri "Garage/S3 path"
    }
```

**Notes:**
- `market_ticks`/`market_candles_1m` are TimescaleDB hypertables (see
  [`DATABASE_ARCHITECTURE.md`](./DATABASE_ARCHITECTURE.md)); they hold no FKs to any other table.
- `candle_corrections` and `candle_correction_outbox` are **not** linked by a real FK; the outbox's
  `correction_id` is only documented (in a migration comment) as the same logical identity as
  `candle_corrections.id` — shown here with no connecting relationship because none is enforced.
  `stale_candle_partition_correction_events` has no FK to `stale_candle_partitions` despite sharing the same
  composite key shape (deliberate, per its migration comment).
- `archive_manifests` is not FK-linked to any hypertable; `target_table`/`storage_uri` are free-text pointers
  into the separate Iceberg/Garage data lake.

## 3. Historical coverage, dataset manifests & research datasets

```mermaid
erDiagram
    historical_backfill_jobs ||--o{ research_dataset_constituents : "source_job_id"
    research_datasets ||--o{ research_dataset_revisions : "research_dataset_id"
    research_datasets ||--o{ dataset_processing_jobs : "research_dataset_id"
    dataset_processing_jobs ||--o{ research_dataset_revisions : "produced_by_job_id"
    research_dataset_revisions ||--o{ research_dataset_constituents : "research_dataset_revision_id"
    research_dataset_revisions ||--o{ research_dataset_revision_publications : "research_dataset_revision_id"
    research_datasets ||--o{ export_jobs : "research_dataset_id"
    research_dataset_revisions ||--o{ export_jobs : "research_dataset_revision_id"
    dataset_processing_jobs ||--o{ stale_partition_reprocessing_jobs : "processing_job_id"

    historical_coverage_ledger {
        bigint instrument_token PK
        varchar timeframe PK
        date trading_date PK
        varchar source
        uuid source_job_id "no FK"
    }
    dataset_manifest_publications {
        uuid job_id PK
        int dataset_version PK
        varchar completeness_status PK
        varchar status
    }
    research_datasets {
        uuid id PK
        varchar dataset_key
        int latest_revision_number
    }
    dataset_processing_jobs {
        uuid id PK
        uuid research_dataset_id FK
        varchar job_type
        varchar flink_job_id
        bigint produced_iceberg_snapshot_id
    }
    research_dataset_revisions {
        uuid id PK
        uuid research_dataset_id FK
        uuid produced_by_job_id FK
        int revision_number
        varchar status
    }
    research_dataset_constituents {
        bigserial id PK
        uuid research_dataset_revision_id FK
        uuid source_job_id FK
        uuid canonical_instrument_id "no FK"
        varchar availability_status
    }
    research_dataset_revision_publications {
        uuid research_dataset_revision_id PK, FK
        varchar event_type PK
        varchar status
    }
    stale_partition_reprocessing_jobs {
        uuid processing_job_id PK, FK
        bigint instrument_token
        date trading_date
        varchar timeframe
    }
    export_jobs {
        uuid id PK
        uuid research_dataset_id FK
        uuid research_dataset_revision_id FK
        uuid canonical_instrument_id "no FK"
        varchar status
    }
```

**Notes:**
- `historical_coverage_ledger.source_job_id` (added in V17) is **not** FK-constrained to
  `historical_backfill_jobs.job_id` in SQL — informational lineage only.
- `dataset_manifest_publications` has no FK to `historical_backfill_jobs` either; its `job_id` column is a
  plain UUID, matched by application-level convention only.
- `research_dataset_constituents.canonical_instrument_id` and `export_jobs.canonical_instrument_id` are
  `NOT NULL` but **not** FK-linked to `canonical_instruments` — see the known-issues note in
  [`DATA_DICTIONARY.md`](./DATA_DICTIONARY.md#known-unclearunenforced-items-for-the-known-issues-register).
- `research_dataset_constituents.source_job_id` *is* FK-constrained to `historical_backfill_jobs(job_id)`
  (conditionally required by a CHECK based on `availability_status`), unlike the other "job lineage" columns in
  this diagram.

## 4. Auth, recovery & calendar (standalone groups)

These tables have no FK relationships to any other table in the schema; they are grouped here only for
completeness.

```mermaid
erDiagram
    exchange_holidays {
        date holiday_date PK
    }
    special_trading_sessions {
        date session_date PK
    }
    auth_session_tokens {
        uuid id PK
        varchar provider
        boolean is_active
    }
    stream_checkpoints {
        bigint instrument_token PK
    }
    data_gap_records {
        uuid gap_id PK
        bigint instrument_token
    }
    eod_reconciliation_reports {
        bigint instrument_token PK
        date trading_date PK
    }
    instrument_master_snapshot_runs {
        uuid run_id PK
        varchar provider
    }
    provider_instrument_master_snapshots {
        bigserial id PK
        uuid run_id FK
    }
    instrument_master_snapshot_runs ||--o{ provider_instrument_master_snapshots : "run_id"
```
