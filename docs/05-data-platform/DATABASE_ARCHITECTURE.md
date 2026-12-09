# Database Architecture — Service 1 (Market Broker Data Cluster, MBDC; formerly Market Data Service)

> Grounded in the actual Flyway migrations under
> [`../../src/main/resources/db/migration`](../../src/main/resources/db/migration) (V1–V29, inspected in
> full for this document) and the JDBC repository / Redis-client classes under
> [`../../src/main/java/com/marketdata`](../../src/main/java/com/marketdata). Prior planning docs
> (`docs/archive/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md`, `docs/archive/HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md`,
> `docs/archive/S1_DATA_DICTIONARY.md`) were used as background/cross-reference only; every statement below was
> re-verified against the current migration SQL, not copied from those documents, because several of them
> describe schema as *proposed* rather than as applied (e.g. `DATABASE_AND_KAFKA_CONTRACTS.md` is explicitly
> headed "Concrete DDL/contract **proposals** for Phase 5").

## 1. Storage tiers and their responsibilities

Service 1 uses three persistence tiers, each with a distinct role:

| Tier | Technology | Role |
|---|---|---|
| **Operational RDBMS / time-series** | PostgreSQL + TimescaleDB extension | System of record for live/recent ticks and 1-minute candles, instrument identity and provider mappings, job/outbox/ledger bookkeeping for ingestion, backfill, corrections, and dataset derivation. |
| **Cache / coordination** | Redis (Lettuce client) | Low-latency latest-quote cache (L2, behind an in-process L1) and a cross-instance atomic counter for numeric trace-ID allocation. Not used for sessions, rate limiting, or Spring Cache annotations — see [`REDIS_USAGE.md`](./REDIS_USAGE.md). |
| **Data lake** | Apache Iceberg tables on Garage (S3-compatible object storage) | Long-term, queryable historical store for derived/corrected candles across all timeframes, written and compacted by the separate `flink-datalake` module (Flink batch/streaming jobs), not by the Spring Boot service's own JDBC code. |

No JPA/Hibernate entities exist in this codebase (`grep` for `@Entity`/`@Table` returns no matches); all
persistence is hand-written JDBC (`Jdbc*Repository` classes using Spring's `JdbcTemplate`/`NamedParameterJdbcTemplate`
pattern). The [`DATA_DICTIONARY.md`](./DATA_DICTIONARY.md) therefore documents tables directly from SQL, not from
annotated entity classes.

## 2. PostgreSQL / TimescaleDB

### 2.1 Hypertables

Only two tables are TimescaleDB hypertables (`create_hypertable(...)` is called exactly twice across all 29
migrations, both in
[`V1__initial_schema.sql`](../../src/main/resources/db/migration/V1__initial_schema.sql)):

| Table | Partitioning column | Purpose |
|---|---|---|
| `market_ticks` | `time` (TIMESTAMPTZ) | Raw/normalized tick-level market data (price, volume, OI, depth) as ingested from live provider feeds. |
| `market_candles_1m` | `bucket` (TIMESTAMPTZ) | The durable, authoritative 1-minute OHLCV candle table; both live aggregation and historical backfill write into it. |

Every other table (instrument master, auth, subscriptions, backfill/coverage jobs, outboxes, research-dataset
metadata, etc.) is a plain PostgreSQL table.

### 2.2 Compression

Compression is configured in two separate steps across two migrations, which is itself a notable finding:

- [`V2__market_candles.sql`](../../src/main/resources/db/migration/V2__market_candles.sql) declares the
  compression **table settings** (`timescaledb.compress = true`, `compress_segmentby = 'instrument_token'`,
  `compress_orderby = '<time column> DESC'`) on both hypertables.
- [`V15__timescaledb_compression_policy.sql`](../../src/main/resources/db/migration/V15__timescaledb_compression_policy.sql)
  later adds the actual **scheduled compression jobs** (`add_compression_policy`). Its own header comment states
  that between V2 and V15, compression was declared but never scheduled, so it never actually ran in
  steady-state — tracked as risk **R11** in `docs/archive/service-1-audit/ARCHITECTURAL_GAPS_AND_RISK_REGISTER.md`.

Current compression policy (as of V15, additive and idempotent-guarded):

| Hypertable | Compress chunks older than |
|---|---|
| `market_ticks` | 7 days |
| `market_candles_1m` | 30 days |

### 2.3 Retention

`market_ticks` originally had a native TimescaleDB retention policy added in
[`V12__tick_canonical_identity_and_retention.sql`](../../src/main/resources/db/migration/V12__tick_canonical_identity_and_retention.sql)
(`add_retention_policy('market_ticks', INTERVAL '90 days')`). That native policy ran entirely inside
TimescaleDB's own job scheduler and dropped chunks purely by age, with no awareness of whether cold-storage
archival had actually completed or been verified -- a silent-data-loss risk if remote archival ever stalled
or failed past the 90-day mark. It was removed in
[`V30__remove_native_tick_retention_policy.sql`](../../src/main/resources/db/migration/V30__remove_native_tick_retention_policy.sql).

Destructive `market_ticks` retention is now performed **exclusively** by the application-level,
archival-verified `HypertableLifecycleScheduler` (`com.marketdata.persistence.archive`): it only drops chunks
older than 30 days after confirming a `VERIFIED` remote `archive_manifests` entry exists for the cutoff date,
and the whole drop step is off by default behind `marketdata.archive.enable-chunk-drop` until explicitly
authorized per environment.

**Batch 7 (KI-57):** prior to this batch, no manifest could ever actually reach `VERIFIED` -- the existing
`GzipJsonlLocalArchiver` only ever wrote `LOCAL_STAGED` manifests, and nothing promoted them further (the
`ArchiveStatus.IN_PROGRESS`/`UPLOADED` states existed in the enum but were unreferenced dead code). This was
fail-safe for the retention gate (it simply never fired), but meant `market_ticks`/`market_depth` had no
actual off-box durability beyond local disk. `HypertableLifecycleScheduler` now runs a step 2a,
`promotePendingRemoteArchives()`, once daily: the new `GarageRemoteArchivePromoter`
(`marketdata.archive.remote.enabled`, off by default) uploads each pending manifest's locally-staged GZIP
JSONL archive to the existing Garage (S3-compatible) object store, re-downloads it, and independently
recomputes its SHA-256 digest before promoting to `VERIFIED` -- only then can the 30-day drop above ever be
satisfied for that trading date. The local staged file is never deleted or mutated regardless of outcome.

- `market_candles_1m` has **no retention policy** in any migration — 1-minute candles are retained indefinitely
  in Postgres (the durable long-term OHLCV record), independent of the Iceberg lake copy.
- No other table (hypertable or plain) has a TimescaleDB-native retention policy configured in the migrations,
  except the manually-documented-but-not-yet-scheduled retention intent noted in `dataset_processing_jobs`' and
  `stale_candle_partitions`' migration comments (V20, V23) — these are explicitly flagged in those files as
  **tracked gaps, not implemented**.

### 2.4 Transaction boundaries

The migrations and repository code reveal several explicit transactional-integrity patterns:

- **Outbox pattern (dual-write safety):** `candle_correction_outbox` (V25) is written in the *same* transaction
  as the correction itself (`CandleCorrectionEngine`'s `@Transactional` method), so a crash between the DB
  commit and the Kafka publish cannot lose the correction event. `dataset_manifest_publications` (V18) and
  `research_dataset_revision_publications` (V28) apply the same pattern for manifest and research-dataset-revision
  Kafka publication respectively.
- **Row-locked sequence allocation:** `research_datasets.latest_revision_number` is incremented via
  `SELECT ... FOR UPDATE` before inserting the corresponding `research_dataset_revisions` row, in one
  transaction, preventing `revision_number` gaps/races (enforced structurally by the
  `UNIQUE (research_dataset_id, revision_number)` constraint from V21 as a backstop).
- **Idempotent job claiming:** `dataset_processing_jobs.idempotency_key` is `UNIQUE`; `stale_candle_partitions`
  uses a `generation`/`claimed_generation` pair (V23) plus a durable per-event ledger table
  `stale_candle_partition_correction_events` (V26) so at-least-once Kafka redelivery of a correction event can
  never double-count, even non-consecutively (the specific bug fixed by V26, documented in its header comment).
- **High-volume hot-path tables deliberately avoid FKs:** `market_ticks.canonical_instrument_id` (V12) and
  `market_candles_1m.canonical_instrument_id` (V13) are both nullable with **no foreign key** to
  `canonical_instruments`, a deliberate trade-off documented in both migrations' headers to avoid per-insert FK
  lock/latency overhead on the tick/candle write hot path.

## 3. Redis

Redis is used for exactly two purposes in this codebase (see [`REDIS_USAGE.md`](./REDIS_USAGE.md) for full
detail):

1. A two-tier (in-process `ConcurrentHashMap` + Redis) latest-quote-per-instrument cache
   (`RedisQuoteCacheWriter`), with an 18-hour TTL and a Lua-script atomic compare-and-swap to reject
   out-of-order updates.
2. A distributed numeric trace-ID range allocator (`NumericTraceIdAllocator`) using `INCRBY` on a single
   persistent counter key (no TTL — this key is meant to live forever as a monotonic counter).

Redis is explicitly **not** the system of record for anything; a Redis outage degrades the quote cache to
"L1-only, stale L2" per `RedisQuoteCacheWriter`'s own class-level documentation, and never blocks tick
ingestion.

## 4. Relationship to the Iceberg / Garage data lake

Operational PostgreSQL storage and the Iceberg/Garage data lake are **separate systems with an explicit,
narrow boundary**, not a shared schema:

- The Spring Boot service (this module) never writes Iceberg data files directly and has no Iceberg/Hadoop/AWS
  SDK dependency on its own classpath. Historical queries and Parquet exports instead shell out to the
  `flink-datalake` module's jar as a **short-lived subprocess**
  (`IcebergHistoricalQueryClient`, `IcebergSnapshotInspectorClient`, `ParquetExportClient`), reading its
  stdout — a deliberate architectural boundary documented in `IcebergHistoricalQueryClient`'s class Javadoc.
- The actual Iceberg writing/compaction/derivation (`DataLakeArchiveJob`, `DatasetDerivationJob`,
  `IcebergCompactionJob`, `IcebergRowDeltaWriter`) lives entirely in `flink-datalake/src/main/java/com/marketdata/datalake`,
  executed as Flink batch/streaming jobs, not inside the Spring Boot process.
- `archive_manifests` (V6) is the oldest explicit link between the two worlds: `target_table` records the
  Iceberg table name and `storage_uri` records the Garage/S3 object path for a given archival run.
- `dataset_processing_jobs.flink_job_id` / `produced_iceberg_snapshot_id` (added in V24) let the Spring service
  track and recover an in-flight Flink job and verify a claimed `COMPLETED` status actually corresponds to a
  committed Iceberg snapshot, without the Spring process itself touching Iceberg.
- `market_candles_1m.correction_sequence` (also V24) is a monotonically increasing per-candle counter used as a
  tie-break ordinal shared with the Iceberg side's `archive_sequence` field, so the derivation job can
  deterministically pick the authoritative row when a backfill publish and a live correction could otherwise
  collide.
- `research_datasets` / `research_dataset_revisions` / `research_dataset_constituents` (V19–V22) are
  **metadata-only** rows in Postgres describing a dataset scope and its published, immutable revisions; the
  actual row data lives exclusively in Iceberg. Superseded revisions are kept indefinitely in Postgres (storage
  cost is a metadata row, not the Iceberg data) per the V21 migration comment.
- `export_jobs` (V29) tracks the lifecycle of an asynchronous Parquet export of an Iceberg-backed revision to a
  Garage-hosted, presigned-URL-downloadable object; the Parquet file itself is produced by
  `flink-datalake`'s `ParquetExportWriter` subprocess, uploaded directly to Garage via the AWS SDK, never
  passing through Postgres.

## 5. Known issues / open items for the known-issues register

- **R11 (compression policy gap, historical):** compression table settings (V2) and the scheduled compression
  policy (V15) were added 13 migrations apart; any environment that ran only up to V14 had compression declared
  but never executing. Resolved as of V15, but worth tracking as a "config without a schedule" anti-pattern.
- **Retention is asymmetric and partially unimplemented:** only `market_ticks` has a TimescaleDB retention
  policy; `dataset_processing_jobs`' 90-day terminal-row retention and `stale_candle_partitions`' 180-day
  reconciled-row archival (both mentioned in `docs/archive/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md` §6) are
  **not implemented** in any migration — explicitly flagged as "TRACKED GAP" in V20's own header comment.
- **`candle_corrections` (V2) primary key is `id`, not `correction_id`:** the header comment in
  [`V25__candle_correction_outbox.sql`](../../src/main/resources/db/migration/V25__candle_correction_outbox.sql)
  describes `correction_id` as "shared with `candle_corrections.correction_id`, see V8" — but
  `candle_corrections` (created in V2) has a column named `id`, not `correction_id`, and V8
  (`V8__adaptive_subscription_selection.sql`) does not touch `candle_corrections` at all. This looks like a
  stale/incorrect cross-reference in the migration comment rather than an actual schema inconsistency (the two
  tables are not joined by FK), but it should be corrected or clarified in source.
- **No DLQ topic exists anywhere in the system** (noted in `DATABASE_AND_KAFKA_CONTRACTS.md` §7.1 as a known,
  explicitly-deferred platform-wide gap, not specific to any one table).
- **`export_jobs`' real end-to-end Spring code path (not just the underlying Garage presigned-URL mechanism)
  was not runtime-verified against live Garage** as of the last `EXECUTION_TRACKER.md` entry for batch-5.6 —
  see [`MIGRATION_HISTORY.md`](./MIGRATION_HISTORY.md) for the exact verification status per migration.
