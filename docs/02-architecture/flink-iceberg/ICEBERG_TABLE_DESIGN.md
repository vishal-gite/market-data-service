# Iceberg Table Design (`historical.candles`)

Source: `flink-datalake/src/main/java/com/marketdata/datalake/iceberg/{HistoricalCandleIcebergSchema,
IcebergCatalogBootstrap,IcebergBootstrapConfig,IcebergRowDeltaWriter}.java`,
`flink-datalake/src/main/java/com/marketdata/datalake/job/IcebergCompactionJob.java`.

## 1. Catalog

`JdbcCatalog` (Apache Iceberg's JDBC-backed catalog implementation), **not** a Hive
metastore and **not** a REST catalog service — chosen (per `IcebergCatalogBootstrap`'s
class javadoc) because it works against any JDBC database: the same Postgres container
S1 already runs, under a dedicated schema/database (`iceberg_catalog` per
`docker-compose.yml`'s `ICEBERG_JDBC_URI: jdbc:postgresql://postgres:5432/iceberg_catalog`),
and H2 in-memory for fast dependency-free tests. Bootstrap is idempotent on every job
startup: `IcebergCatalogBootstrap.bootstrapTable()` creates the `historical` namespace and
`historical.candles` table only if absent, otherwise **loads** the existing table so
subsequent schema/partition changes must go through `UpdateSchema`/`UpdatePartitionSpec`
APIs, never a drop-and-recreate.

Storage I/O is `org.apache.iceberg.aws.s3.S3FileIO` whenever `DATALAKE_S3_ENDPOINT` is
configured (`IcebergCatalogBootstrap.catalogProperties`), pointed at Garage — see
`GARAGE_STORAGE.md`.

## 2. Table schema (`HistoricalCandleIcebergSchema.SCHEMA`)

| # | Field | Type | Required | Notes |
|---|---|---|---|---|
| 1 | `record_id` | `string` | yes | |
| 2 | `canonical_instrument_id` | `string` | yes | Part of the equality-delete/correction key. |
| 3 | `provider` | `string` | yes | |
| 4 | `provider_instrument_token` | `long` | yes | **Not** used as the correction equality key — ambiguous across providers (see §4). |
| 5 | `exchange` | `string` | yes | |
| 6 | `segment` | `string` | yes | |
| 7 | `trading_symbol` | `string` | yes | |
| 8 | `candle_interval` | `string` | yes | `"1m"`, `"3m"`, `"5m"`, `"10m"`, `"15m"`, `"30m"`, `"1h"`, `"1d"`. Part of the equality-delete key. |
| 9 | `bucket_start_time` | `timestamp with zone` | yes | Part of the equality-delete key. Partitioned on via `day(bucket_start_time)`. |
| 10 | `bucket_end_time` | `timestamp with zone` | yes | |
| 11 | `open` | `decimal(18,4)` | yes | BigDecimal end-to-end — the platform-wide "no floating point for financial prices" rule. |
| 12 | `high` | `decimal(18,4)` | yes | |
| 13 | `low` | `decimal(18,4)` | yes | |
| 14 | `close` | `decimal(18,4)` | yes | |
| 15 | `volume` | `long` | yes | |
| 16 | `open_interest` | `long` | optional | |
| 17 | `source_job_id` | `string` | yes | |
| 18 | `source_chunk_id` | `string` | yes | |
| 19 | `ingested_at` | `timestamp with zone` | yes | |
| 20 | `schema_version` | `int` | yes | |
| 21 | `archive_sequence` | `int` | optional | Correction-ordering field: a `null` value is treated as the lowest possible precedence (legacy rows) in authoritative-candidate selection (see §4). |

Timestamps use microsecond precision to match `java.time.Instant` truncated to micros —
what the upstream JSON producer emits. Field order/types must stay consistent with
`com.marketdata.datalake.sink.ArchiveRecordRowConverter`, which builds Flink `Row`s in
this exact column order for `FlinkSink.forRow(...)`.

## 3. Partition spec and evolution

```java
PartitionSpec.builderFor(HistoricalCandleIcebergSchema.SCHEMA)
        .day("bucket_start_time")
        .build();
```

**Daily partitioning on `bucket_start_time`** — chosen (per `IcebergCatalogBootstrap`'s
inline comment) as "appropriate for time-series candle data at this volume: avoids the
small-file explosion that per-instrument partitioning would cause, while keeping
time-range queries/compaction cheap." This spec is applied **only at table creation**
(`bootstrapTable`); because `bootstrapTable()` loads (not recreates) an existing table,
any future partition-spec change must go through Iceberg's partition-evolution API
(`UpdatePartitionSpec`) explicitly — the codebase does not currently perform such an
evolution; the single `day(bucket_start_time)` spec above is the only spec present in
source.

`IcebergRowDeltaWriter.replace()` recomputes the partition key from a **freshly refreshed**
`Table` on every retry attempt (never cached across attempts), specifically so that a
partition-spec change that lands between retries is picked up automatically rather than
silently using stale spec metadata (`IcebergRowDeltaWriter` class javadoc, "Partition
evolution compatibility").

**Known scope limitation** (explicitly documented in `IcebergRowDeltaWriter`'s class
javadoc): all rows passed to one `replace()` call must resolve to a single partition
under the current spec. A caller spanning multiple partitions must invoke `replace()`
once per partition; `IcebergRowDeltaWriter` does not internally fan out and throws
`IllegalArgumentException` if rows resolve to more than one partition path.

## 4. Snapshot semantics — snapshot IDs are **not** chronological sequence numbers

Every commit to `historical.candles` — whether an `append()` from the streaming archive
job or a `RowDelta` commit from the derivation job — produces a new Iceberg **snapshot**,
identified by `Snapshot.snapshotId()` (a `long`). **Iceberg snapshot IDs must not be
assumed to be chronologically monotonic sequence numbers.** This is not explicitly
asserted as a standalone doc comment in this codebase's source, but it follows directly
from, and is load-bearing for, two mechanisms actually implemented here:

- `IcebergRowDeltaWriter.OPERATION_ID_PROPERTY` (`"marketdata.row-delta-operation-id"`)
  is stored in the **snapshot summary**, not derived from the snapshot id itself —
  `isOperationAlreadyCommitted(table, operationId)` must scan `table.snapshots()` and
  compare each snapshot's summary property, precisely because the snapshot id carries no
  semantic ordering or identity information about *which logical operation* produced it.
- The Spring-side `IcebergSnapshotInspectorClient`/`SnapshotInspector` reconciliation path
  (used by `DerivationJobStatusPoller.onFinished`) records whichever snapshot id is
  `table.currentSnapshot()` **at the moment it is queried** as `produced_iceberg_snapshot_id`
  — this is the table's current HEAD snapshot after a specific job run, not a value
  derived from counting or ordering snapshot ids. Treating the recorded id as "the Nth
  snapshot" or inferring recency purely from its numeric value would be incorrect; its
  only reliable meanings are (a) "the table's HEAD immediately after this job finished"
  and (b) whatever its own summary/`parentId`/timestamp metadata say when read through
  the Iceberg API.
- Candle "authoritativeness" is explicitly **not** snapshot-id-based: it is determined by
  `archive_sequence` (an application-level correction-ordering field on each *row*, §2),
  compared via `sequenceValue()` in `IcebergRowDeltaWriter`, never by comparing snapshot
  ids against each other.

## 5. Compaction / maintenance (`IcebergCompactionJob`)

A **second, independent, periodically-run** Flink job entrypoint (not embedded in the
always-on streaming graph), motivated by Risk R10
(`docs/archive/service-1-audit/ARCHITECTURAL_GAPS_AND_RISK_REGISTER.md`): `DataLakeArchiveJob`
commits a new Iceberg snapshot/Parquet file on every checkpoint with no compaction, so
small files accumulate indefinitely. Uses the Flink-native
`org.apache.iceberg.flink.maintenance.api.TableMaintenance` API.

```mermaid
flowchart TD
    START[IcebergCompactionJob.main] --> RM{COMPACTION_MANIFEST_REWRITE_ENABLED\ndefault true}
    RM -->|true, table has snapshot| RWM[One-shot RewriteManifests.commit\nmetadata-only, no data/snapshot deletion]
    RM -->|false or no snapshot yet| SKIP1[Skip]
    RWM --> TM[TableMaintenance.forTable\nrate-limited pipeline]
    SKIP1 --> TM
    TM --> RDF["RewriteDataFiles\ntargetFileSizeBytes (default 512MiB)\nminInputFiles (default 5)\npartialProgressEnabled, maxCommits=10\ntriggers: scheduleOnCommitCount OR scheduleOnInterval"]
    TM --> ES{COMPACTION_EXPIRE_SNAPSHOTS_ENABLED\ndefault FALSE}
    ES -->|true| EXP["ExpireSnapshots\nmaxSnapshotAge (default 7 days)\nretainLast (default 10)\nscheduleOnInterval"]
    ES -->|false| SKIP2[Pipeline identical to\npre-Batch-5.3 RewriteDataFiles-only graph]
```

| Setting | Env var | Default |
|---|---|---|
| Target compacted file size | `COMPACTION_TARGET_FILE_SIZE_BYTES` | `512 * 1024 * 1024` (512 MiB) |
| Minimum input files to trigger rewrite | `COMPACTION_MIN_INPUT_FILES` | `5` |
| Maintenance rate limit | `COMPACTION_RATE_LIMIT_MINUTES` | `60` |
| Expire snapshots enabled | `COMPACTION_EXPIRE_SNAPSHOTS_ENABLED` | `false` |
| Expire: max snapshot age | `COMPACTION_EXPIRE_MAX_SNAPSHOT_AGE_MINUTES` | `7 * 24 * 60` (7 days) |
| Expire: retain last N snapshots | `COMPACTION_EXPIRE_RETAIN_LAST_N` | `10` |
| Manifest rewrite enabled | `COMPACTION_MANIFEST_REWRITE_ENABLED` | `true` |

- **`RewriteManifests`** (manifest reorganization only — no data-file or snapshot
  deletion) is default-**enabled**: it is safe to run unconditionally since it cannot
  lose data. It is a one-shot action run directly against the loaded `Table` at job
  startup (not part of the streaming `TableMaintenance` pipeline, because the bundled
  `iceberg-flink-runtime` version does not offer it as a Flink-native maintenance task).
  No-ops cleanly against a table with no current snapshot (freshly bootstrapped empty
  table).
- **`RewriteDataFiles`** (actual small-file compaction) runs inside the streaming
  `TableMaintenance` pipeline with two independent trigger conditions (a
  `TriggerEvaluator` requires at least one to fire): `scheduleOnCommitCount(minInputFiles)`
  — fires after enough new small-file commits accumulate, addressing the R10
  small-file-accumulation problem directly — and `scheduleOnInterval(rateLimitMinutes)`
  as a time-based safety net so compaction still runs periodically during low-commit
  periods.
- **`ExpireSnapshots`** (destructive: deletes expired snapshots *and* their orphaned
  data files) is **disabled by default** and gated behind
  `COMPACTION_EXPIRE_SNAPSHOTS_ENABLED` — per the explicit owner's mandate cited in the
  job's class javadoc: "destructive retention execution must stay opt-in." When
  disabled, the maintenance pipeline is identical to the pre-Batch-5.3
  `RewriteDataFiles`-only graph — i.e. **retention safety is the default posture**; an
  operator must explicitly opt in to snapshot/data expiry.
  - **Known limitation (Batch 3 / R1.05, KI-48)**: this maintenance task has no
    awareness of which snapshot ids are currently pinned by a published
    `ResearchDatasetRevision` or recorded as a `DatasetProcessingJob
    .producedIcebergSnapshotId()`. If enabled, it could expire a snapshot a published
    revision still depends on. Batch 3 closed the *silent* half of this risk —
    `RevisionSnapshotResolver`/`IcebergSnapshotInspectorClient.resolveLatest()` now
    always verify (even for a single candidate) that a pinned snapshot id still
    exists, failing loudly via `IcebergQueryFailedException` rather than returning
    a stale/unverified pin — but does not *prevent* the expiration itself. Before
    enabling `COMPACTION_EXPIRE_SNAPSHOTS_ENABLED` in production, add Iceberg
    snapshot tags/refs (which `ExpireSnapshots` already honors automatically) for
    every snapshot id a published revision or recorded processing-job outcome
    references.
- **Concurrency safety**: `JdbcLockFactory` reuses the same Postgres JDBC catalog
  connection (a dedicated `flink_maintenance_lock` table created on first use via
  `INIT_LOCK_TABLES_PROPERTY=true`) so only one compaction run can be in-flight for the
  table at a time, even if the job is invoked concurrently by an external scheduler.

## 5.1 Catalog properties — table configuration

| Property | Value |
|---|---|
| `uri` | `ICEBERG_JDBC_URI` |
| `jdbc.user` / `jdbc.password` | `ICEBERG_JDBC_USER` / `ICEBERG_JDBC_PASSWORD` |
| `warehouse` | `ICEBERG_WAREHOUSE` (e.g. `s3://market-data-lake/warehouse`) |
| `jdbc.schema-version` | `V1` |
| `io-impl` | `org.apache.iceberg.aws.s3.S3FileIO` (only set if `DATALAKE_S3_ENDPOINT` is present) |
| `s3.endpoint` / `s3.access-key-id` / `s3.secret-access-key` | `DATALAKE_S3_*` |
| `s3.path-style-access` | `true` |

## 6. Verified vs. not independently re-verified

**Verified via real runtime evidence this session**
(`docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md`): a real Iceberg table metadata
object was read from Garage (`s3://market-data-lake/warehouse/historical/candles/metadata/00001-....json`)
by a live `DatasetDerivationJob` run; a real filtered `SnapshotScan` executed
successfully against it.

**Not independently re-verified in this documentation pass**:

- `IcebergCompactionJob`'s `RewriteDataFiles` is confirmed in
  `docs/archive/service-1-phase5/CURRENT_STATE_VALIDATED.md`/`SESSION_EVIDENCE_SUMMARY.md` and
  `FLINK_EXECUTION_AND_RECOVERY.md` §4 as **wiring-tested, not behavior-verified** —
  real compaction behavior under production file-count/size distributions has not been
  exercised against a live cluster.
- `ExpireSnapshots` (and its interaction with concurrently-running derivation/archive
  jobs under its default-disabled, opt-in configuration) has not been exercised live in
  this environment.
- `RewriteManifests`'s one-shot startup execution has not been separately runtime-verified
  against a table with a non-trivial manifest count.
