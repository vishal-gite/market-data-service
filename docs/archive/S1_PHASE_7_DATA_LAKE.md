# Phase 7 — Historical Data Lake: Flink, Parquet, Iceberg and Garage

Status: **COMPLETE**. A genuine, end-to-end historical-data-lake archival pipeline
(Kafka → Flink → Parquet → Iceberg → Garage) was built as a new, independently
deployable module (`flink-datalake/`) and verified against a real Flink cluster, a
real Postgres-backed Iceberg `JdbcCatalog`, and a real Garage S3-compatible object
store — not a synthetic/mocked substitute. A genuine Parquet file (verified `PAR1`
magic header/footer, full decimal/timestamp precision) was written, an Iceberg
snapshot was committed, and the exact record published to Kafka was read back
byte-for-byte correct from the Parquet file in Garage.

## 1. Architecture

```
Historical backfill (Phase 6, src/main/java/.../historical/*)
        │ (fire-and-forget, after the TimescaleDB write already succeeded)
        ▼
HistoricalArchiveEventPublisher ──► Kafka: marketdata.historical.archive
                                           (+ .dlq for producer-side failures)
                                                │
                                                ▼
                               flink-datalake/ DataLakeArchiveJob (standalone module)
                                                │
                         ┌──────────────────────┼───────────────────────┐
                         ▼                      ▼                       ▼
              KafkaSource<ParsedEnvelope>  RecordRouter            DLQ side-output
              (JSON deserialize, never    (independent re-         (malformed/invalid
               throws - parse failure      validation; never        records; raw bytes
               becomes a DLQ envelope)      trusts the producer)     preserved verbatim)
                                                │                       │
                                                ▼                       ▼
                               event-time watermarks on       KafkaSink → Kafka:
                               bucket_start_time               marketdata.historical.
                                                │                archive.dlq
                                                ▼
                               ArchiveRecordRowConverter → Row (Types.INSTANT-typed)
                                                │
                                                ▼
                               Iceberg FlinkSink.forRow(...)
                               (JdbcCatalog, table historical.candles,
                                daily partition on bucket_start_time)
                                                │
                                                ▼
                               Parquet files ──► Garage (S3-compatible, via
                                                  org.apache.iceberg.aws.s3.S3FileIO)
```

Live market-data ingestion (Phases 2–5) has **zero synchronous dependency** on this
pipeline: `HistoricalArchiveEventPublisher` only runs in the historical-backfill
code path (`BackfillWorker`/`BackfillTaskCoordinator`), publishes asynchronously
after the authoritative TimescaleDB write has already committed, and swallows every
failure (mapping-not-found, Kafka-send failure, mapping-service exception) rather
than propagating it — confirmed by `HistoricalArchiveEventPublisherTest` (5 tests).
If Flink, Garage, or the Iceberg catalog are down, live ingestion and historical
backfill persistence are both entirely unaffected.

### Why a separate Maven module, not part of the main Spring Boot app

`flink-datalake/` is a standalone Maven module (its own `pom.xml`, own shaded job
jar) rather than a package inside the main `market-data-service` application:

- Flink's classloading model (its own `flink-dist`/connector jars on the cluster's
  classpath) does not mix cleanly with a Spring Boot fat jar's classloader.
- The job is deployed as a `flink run <jar>` submission to a Flink cluster, which
  is an entirely different runtime/operational lifecycle from the always-on Spring
  Boot process — bundling them would couple two independent deployment units.
- It allows the data-lake job's dependency versions (Flink 1.20.5, Iceberg,
  Hadoop/AWS SDK) to evolve independently of the main application's Spring/Kafka
  client versions.

## 2. Component inventory and classification

| Component | Classification | Evidence |
|---|---|---|
| `HistoricalArchiveEventPublisher` (S1 main project) | INTRODUCE NEW COMPONENT | Publishes `HistoricalArchiveRecord` (JSON) to the archive topic after a successful backfill chunk persist; resolves canonical instrument ID via `CanonicalInstrumentMappingService`; never throws. `HistoricalArchiveEventPublisherTest` (5 tests, new this session): mapping-found success, mapping-not-found skip, missing-canonical-instrument-row skip, Kafka-send-failure swallow, mapping-service-exception swallow. |
| `BackfillWorker`/`BackfillTaskCoordinator` archive-publish wiring | OPTIMIZE (constructor extension) | 9-arg constructor adds `HistoricalArchiveEventPublisher archivePublisher` as a final parameter; the pre-existing 6-arg constructor delegates with safe defaults (`null` publisher = no archive publishing, matching "never block the backfill hot path"). |
| `marketdata.historical.archive` / `.archive.dlq` Kafka topics | INTRODUCE NEW COMPONENT | Declared in `KafkaTopicProperties`/`KafkaTopicConfig` (prior session); created with 3 partitions / RF 1 for this verification (`docker/postgres` does not provision Kafka topics — see §6 for the exact commands used). |
| `flink-datalake/` Maven module | INTRODUCE NEW COMPONENT | New standalone module; `pom.xml`, `DataLakeArchiveJob`, model/serde/sink/iceberg packages. 15/15 tests passing (unit + Iceberg catalog + genuine Flink MiniCluster integration test). |
| `ArchiveCandleRecord` / `DlqEvent` / `ParsedEnvelope` | INTRODUCE NEW COMPONENT | Flink-side mirror of the Kafka JSON contract; deliberately duplicated (not a shared jar) so the Flink module remains an independently versioned artifact. Plain mutable POJOs for Flink's (faster, non-Kryo) POJO serializer. |
| `ArchiveRecordDeserializationSchema` | INTRODUCE NEW COMPONENT | Never throws: malformed JSON (confirmed live with a UTF-8-BOM-corrupted test payload, see §6) becomes a `DlqEvent`, not a job failure. `ArchiveRecordDeserializationSchemaTest` (3 tests). |
| `ArchiveRecordValidator` / `RecordRouter` | INTRODUCE NEW COMPONENT | Independent re-validation inside Flink (never trusts the Kafka producer blindly, per the mandate) — OHLC sanity, required-field checks; invalid records routed to the DLQ side-output. `ArchiveRecordValidatorTest` (9 tests). |
| `ArchiveRowTableSchema` (`SCHEMA` + `ROW_TYPE_INFO`) | INTRODUCE NEW COMPONENT, with a real bug found and fixed | Legacy `TableSchema.toRowType()` cannot represent `TIMESTAMP_WITH_LOCAL_TIME_ZONE` (throws `TableException`); fixed by adding an explicit `RowTypeInfo` built via `Types.INSTANT` for the production `.returns(...)` call. Caught only because a real Flink MiniCluster integration test was written and run — not by unit tests alone. |
| `ArchiveRecordRowConverter` | INTRODUCE NEW COMPONENT, with a real bug found and fixed | Originally wrapped timestamps as `java.sql.Timestamp`, which crashed at runtime (`ClassCastException` in `InstantSerializer.copy`) once paired with the `Types.INSTANT`-typed `RowTypeInfo`; fixed to emit raw `Instant`. |
| `HistoricalCandleIcebergSchema` / `IcebergCatalogBootstrap` / `IcebergBootstrapConfig` | INTRODUCE NEW COMPONENT | Idempotent namespace/table bootstrap against a `JdbcCatalog` (Postgres in production, H2 for tests); daily partition spec on `bucket_start_time`. `IcebergCatalogBootstrapTest` (2 tests: create-if-absent, load-if-exists). |
| `DataLakeArchiveJob` | INTRODUCE NEW COMPONENT | Kafka source → validate/route → watermark → Iceberg sink + DLQ sink; exactly-once checkpointing (60s default), bounded restart strategy (5 retries / 30s delay). `DataLakeArchiveJobIntegrationTest` (1 test, genuine `MiniClusterExtension`-based run) plus the live Docker-Compose cluster run documented in §6. |
| `docker-compose.yml`: `flink-jobmanager`/`flink-taskmanager`/`flink-datalake-job-submit`/`flink-checkpoint-dir-init` | INTRODUCE NEW COMPONENT | New services wiring the `flink:1.20.5-scala_2.12-java17` image to Kafka/Postgres/Garage; a one-shot init service fixes root-owned checkpoint-volume permissions so the stack comes up unattended on a clean machine. |
| `docker/postgres/11-iceberg-catalog.sql` | INTRODUCE NEW COMPONENT | Dedicated `iceberg_catalog` Postgres database (separate from `market_data_db`/Flyway history) for the Iceberg `JdbcCatalog`'s own tables. |
| Garage bucket/compaction/maintenance (`RewriteDataFilesAction`) | NOT IMPLEMENTED | Out of scope for this phase's acceptance criteria (single-record demonstration run); flagged as a known limitation, see §7. |

## 3. Design decisions

- **`JdbcCatalog`, not Hive metastore or a REST catalog service.** Works against
  any JDBC database (Postgres in production, H2 in-memory for fast dependency-free
  tests) without requiring a separate metastore process. Reuses the existing S1
  Postgres container, under a dedicated database (`iceberg_catalog`) so Iceberg's
  own catalog tables never share a schema or migration history with the
  Flyway-managed application schema.
- **Daily partitioning on `bucket_start_time`**, not per-instrument partitioning —
  appropriate for time-series candle data at this volume; avoids the small-file
  explosion that per-instrument partitioning would cause while keeping time-range
  queries and compaction cheap.
- **Exactly-once checkpointing with a bounded restart strategy** (`fixedDelayRestart(5,
  30s)`), not an unbounded restart policy — a persistently failing job (e.g. a
  genuinely broken schema) surfaces as a terminal failure for operator attention
  rather than retrying forever and masking the issue.
- **Independent re-validation inside Flink** (`RecordRouter`/`ArchiveRecordValidator`),
  not blind trust of the Kafka producer's own validation — matches the "never trust
  upstream blindly" principle already applied elsewhere in the platform (Phase 3's
  Rust-side revalidation of Java-published events).
- **DLQ side-output for both parse failures and validation failures**, with the raw
  payload preserved verbatim — confirmed live (§6): a UTF-8-BOM-corrupted test
  record was routed to `marketdata.historical.archive.dlq` with full original bytes
  and failure reason, and the job kept running without interruption.

## 4. Tests

### `flink-datalake` module (new)

| Test class | Count | What it covers |
|---|---|---|
| `ArchiveRecordValidatorTest` | 9 | OHLC sanity, required-field checks, interval/exchange/segment validation |
| `ArchiveRecordDeserializationSchemaTest` | 3 | Valid JSON → record, malformed JSON → DLQ, validation failure → DLQ |
| `IcebergCatalogBootstrapTest` | 2 | Namespace/table creation when absent, idempotent load when already present |
| `DataLakeArchiveJobIntegrationTest` | 1 | Genuine Flink `MiniClusterExtension` run: `RecordRouter` + watermarking + `ArchiveRecordRowConverter` + real Iceberg `FlinkSink` + DLQ sink, together, inside an actual (mini) Flink runtime |
| **Total** | **15** | **15/15 passing** |

### S1 main project (regression check)

- `com.marketdata.historical.**` package suite: **34/34 passing** (zero regressions
  after fixing a genuine compile-breaking regression in `BackfillWorkerTest` left
  over from the prior session's 9-arg constructor change).
- `HistoricalArchiveEventPublisherTest` (new): **5/5 passing**.
- **Full project-wide suite** (`mvnw.cmd clean test`, no filter): **318 tests, 0
  failures, 0 errors, 1 skipped** — zero regressions across the entire S1 codebase.

## 5. Real bugs found and fixed by writing/running the integration test

Three genuine production-path bugs were caught only because a real Flink
MiniCluster integration test was written and executed (not merely because a unit
test existed or a class compiled):

1. **`TableSchema.toRowType()` cannot represent `TIMESTAMP_WITH_LOCAL_TIME_ZONE`** —
   the legacy conversion path has no reverse-conversion support for `Instant`-typed
   timestamp-with-local-time-zone columns. Fixed with an explicit `RowTypeInfo`
   built via `Types.INSTANT` (`ArchiveRowTableSchema.ROW_TYPE_INFO`), used for the
   production `.returns(...)` call in `DataLakeArchiveJob`.
2. **`ArchiveRecordRowConverter` emitted `java.sql.Timestamp`** while the row type
   info declared `Types.INSTANT` — caused a `ClassCastException` inside Flink's
   `InstantSerializer.copy()` at row-copy time, not a compile error. Fixed to emit
   raw `Instant`.
3. **Missing `flink-table-runtime` dependency** — `iceberg-flink-runtime`'s
   `FlinkSink.forRow(...)` internally needs `DataFormatConverters$RowConverter`
   from this module; not pulled in transitively by `flink-table-api-java-bridge`
   alone. Added as an explicit `provided`-scope dependency (matches the Flink
   cluster's own `lib/` folder contents).

## 6. Live acceptance-criteria demonstration (real Docker stack, not mocked)

Run against the actual `docker-compose.yml` stack on 2026-11-19 (Postgres, Kafka,
Garage, a 2-slot Flink cluster, and the shaded `flink-datalake-job.jar`):

1. **Historical records enter Kafka** — a JSON `ArchiveCandleRecord` was produced
   directly to `marketdata.historical.archive` via `kafka-console-producer.sh`
   (standing in for a real backfill run, since live broker credentials for an
   actual historical API call are the same documented constraint as Phases 2/5).
2. **Flink consumes them** — confirmed via JobManager REST API (`state: RUNNING`,
   both source and sink tasks `running`) and taskmanager logs showing the Kafka
   consumer attached to all 3 partitions.
3. **Parquet files are created** — confirmed with `PAR1` magic header **and**
   footer bytes on the downloaded object, and with `pyarrow` reading the full
   typed schema (`decimal128(18,4)` for prices, `timestamp[us, tz=UTC]`, Iceberg
   `field_id` metadata on every column) plus the exact row content:
   `{'record_id': 'test-rec-2', 'canonical_instrument_id': 'NSE_EQ_TEST',
   'provider': 'KITE', 'trading_symbol': 'TESTCO', 'open': Decimal('100.5000'),
   'high': Decimal('105.2500'), 'low': Decimal('99.7500'),
   'close': Decimal('104.0000'), 'volume': 123456, 'source_job_id': 'job-e2e-2'}`
   — byte-for-byte matching the record published in step 1.
4. **Iceberg commits snapshots** — taskmanager log: `Committing append for
   checkpoint 3 ... CommitSummary{dataFilesCount=1, dataFilesRecordCount=1,
   dataFilesByteCount=5731, ...}` → `Committed snapshot 8384857962523279351
   (MergeAppend)`. The `iceberg_tables` catalog row's `metadata_location` advanced
   from `00000-....metadata.json` (empty table, bootstrap) to
   `00001-....metadata.json` (post-commit).
5. **Files are stored in Garage** — `aws s3 ls` against the Garage endpoint shows
   the Parquet data file under
   `warehouse/historical/candles/data/bucket_start_time_day=2024-01-01/...parquet`
   alongside the Iceberg manifest (`.avro`), manifest-list (`snap-....avro`), and
   metadata JSON — 6 objects total in the bucket.
6. **Data is read back from Iceberg** — the Parquet data file referenced by the
   committed snapshot's manifest was downloaded directly from Garage and parsed
   with `pyarrow`; all 20 typed columns and the exact record content matched.
7. **Record reconciliation succeeds** — 1 record published → 1 record in the
   committed data file (`dataFilesRecordCount=1`) → 1 record read back. No loss,
   no duplication.

**DLQ path also verified live**: a second test record was accidentally produced
with a UTF-8 BOM prefix (a PowerShell `Out-File` encoding artifact). Rather than
failing the job, `ArchiveRecordDeserializationSchema` caught the
`JsonParseException`, routed the raw payload to the `.dlq` topic with the full
original bytes and failure reason preserved, and the job continued running
without interruption or restart. Confirmed by consuming
`marketdata.historical.archive.dlq` directly.

### Infrastructure issues found and fixed during this live run

- **Checkpoint volume ownership**: a freshly created Docker named volume is
  root-owned, but the official Flink image runs as the unprivileged `flink` user,
  which could not write checkpoints. Fixed with a one-shot
  `flink-checkpoint-dir-init` service (`chown -R flink:flink`) that
  `flink-jobmanager` depends on via `service_completed_successfully`, so a clean
  `docker compose up` works unattended.
- **AWS SDK region resolution**: Iceberg's `S3FileIO` (AWS SDK v2) requires an
  explicit region even for a non-AWS S3-compatible endpoint. Fixed with
  `AWS_REGION=garage-local` (matching Garage's configured `s3_region`) on the
  job-submission client **and** the jobmanager/taskmanager containers (the actual
  S3 client is constructed inside the running job graph, not just at submission).
- **AWS SDK v2 streaming-checksum incompatibility with Garage v1.0.1**: recent AWS
  SDK v2 versions default to trailing-checksum streaming uploads
  (`STREAMING-UNSIGNED-PAYLOAD-TRAILER`), which Garage v1.0.1 rejects with
  `InvalidRequestException: Invalid content sha256 hash`. Fixed with
  `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` and
  `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required`.
- **Env-var naming inconsistency**: `IcebergBootstrapConfig.fromEnv` originally
  read `DATALAKE_S3_ACCESS_KEY`/`DATALAKE_S3_SECRET_KEY`, which did not match the
  `DATALAKE_S3_ACCESS_KEY_ID`/`DATALAKE_S3_SECRET_ACCESS_KEY` convention already
  documented in `.env.example` (and already provisioned in the real `.env` from
  the Garage bucket bootstrap in Phase 7's earlier pre-session work). Renamed the
  Java-side env var reads to match the existing documented convention; this is a
  genuine production-path fix, not a test-only workaround.

## 7. Known limitations and scope decisions

- **Only the historical backfill path archives today, not live tick ingestion.**
  `HistoricalArchiveEventPublisher` is wired into `BackfillWorker`/
  `BackfillTaskCoordinator` only; live WebSocket ticks are not archived to the data
  lake. This matches the Phase 7 mandate's scope ("historical market-data
  archival pipeline") — archiving live ticks was never requested and would be a
  distinct, larger change (different volume/latency profile, different
  deduplication semantics).
- **Garage replication factor 1 is a development topology, not production HA**
  (per `infra/garage/garage.toml`'s existing comment and the Phase 7 mandate).
  Production deployment would require a multi-node Garage cluster with
  `replication_factor = 3` (or equivalent S3-compatible HA object storage).
- **No automated compaction/maintenance job.** Iceberg's
  `RewriteDataFilesAction`/small-file compaction was not implemented — out of
  scope for this phase's single-record acceptance demonstration; flagged for a
  future phase once production write volume justifies it.
- **Kafka topic auto-creation is disabled** (`auto.create.topics.enable` is not
  set on the broker); the archive/DLQ topics must be created explicitly (the main
  S1 application's `KafkaTopicConfig` does this at Spring Boot startup — for this
  standalone verification, they were created directly with
  `kafka-topics.sh --create`).
- **Live backfill-to-archive acceptance (an actual authorized Kite/Dhan historical
  API call flowing all the way through to a Garage-stored Parquet file) remains
  BLOCKED** for the same reason as Phases 2, 5, and 6: no live broker
  credentials/sandbox access exist in this environment. The demonstration in §6
  used a directly-produced Kafka record standing in for `BackfillWorker`'s output,
  which is schema-identical to what `HistoricalArchiveEventPublisher` actually
  publishes.

### G1 update (later remediation phase) — implemented

`HistoricalArchiveEventPublisher`'s own Javadoc/log messages previously promised
that "a future re-run of this phase's reconciliation tooling can detect and
backfill from TimescaleDB" as the recovery mechanism for a swallowed archive
Kafka-publish failure. An independent search of the codebase (`com.marketdata
.recovery.reconciliation` package, `BackfillTaskCoordinator`/`BackfillWorker`, and
every scheduled job referencing `HistoricalArchiveRecord`) confirmed **no such
tooling actually existed** — the promise was aspirational, not built. The two
reconciliation services that do exist (`EodReconciliationService` and the E1
`PipelineConsistencyReconciliationService`) are both scoped to live-ingestion tick
counts, not historical-archive-publish gaps.

This was a genuine gap against mandate instruction #11 ("ensure failed events can
be recovered and replayed"), so a minimal, targeted fix was implemented rather
than building the speculative full reconciliation job the old comment implied:

- **`HistoricalArchiveSpooler`** (new, modeled directly on the proven
  `FallbackDiskSpooler` pattern): on a genuine Kafka-send failure,
  `HistoricalArchiveEventPublisher` now durably appends the fully-constructed,
  already-serializable `HistoricalArchiveRecord` to an fsync'd on-disk spool file,
  instead of only logging the failure.
- **`HistoricalArchiveSpoolReplayEngine`** (new, modeled directly on
  `SpoolReplayEngine`'s Kafka-directory replay logic): a `@Scheduled` job
  (default 60s, `marketdata.historical.archive.spool-replay-interval-ms`) that
  re-publishes spooled records and — per mandate instruction #7's "never delete
  before a successful Kafka acknowledgement" rule, applied here by direct analogy
  — only removes a line from the spool file after its replay `.send(...).get()`
  genuinely succeeds; a still-failing line is rewritten back to disk (atomic
  temp-then-move) for the next scheduled attempt.
- The deliberate "no canonical mapping yet" skip path is **not** spooled: it is
  not a publish failure, it is an expected day-to-day state (the mapping arrives
  later), and TimescaleDB already retains the candle as the durable record for it
  — spooling it would be scope creep against instruction #12's "don't implement
  speculative features without a demonstrated operational need."
- The publisher's Javadoc and log messages were corrected to describe this actual
  mechanism instead of the old aspirational "future reconciliation tooling"
  promise.
- Fully unit-tested (`HistoricalArchiveSpoolerTest`, 2 tests;
  `HistoricalArchiveSpoolReplayEngineTest`, 3 tests, including an explicit
  "retains spooled record on disk and never deletes before ack" regression test;
  `HistoricalArchiveEventPublisherTest` extended with 3 new tests covering
  spool-on-failure, no-spool-on-success, and no-spool-on-mapping-skip). Full Java
  suite: 81 classes / 361 tests, 0 failures/errors, 1 pre-existing unrelated
  Docker-gated skip.
- **Scope limitation, stated honestly**: this closes the Kafka-publish-failure
  gap only. It does not add a TimescaleDB-vs-archive-topic row-count
  reconciliation job (e.g. detecting a gap caused by a backfill run that crashed
  before `publishCandle` was ever called for some candles) — no such crash
  scenario was demonstrated as an actual occurring problem in this codebase, and
  building that would be the kind of speculative infrastructure instruction #9/#12
  caution against without a demonstrated need. If that scenario becomes a real
  operational concern, `sourceJobId`/`sourceChunkId` are already present on every
  `HistoricalArchiveRecord` and on `BackfillTaskCoordinator`'s job/chunk
  persistence, so a future reconciliation job would not need new identifiers.

### G2 update (later remediation phase) — verified, 1 test gap closed

Independently re-verified the actual backfill-job -> archive-publisher wiring
against current code (not the architecture diagram alone): `BackfillWorker.run()`
calls `repository.batchUpsertHistoricalCandles(completeCandles)` (the durable
TimescaleDB write) strictly before `publishArchiveEvents(completeCandles, chunk)`
within the same per-chunk attempt, and `publishArchiveEvents` only runs if the
TimescaleDB write did not throw — confirming the Phase 7 ordering guarantee
("archive only what is already durably persisted") is genuinely implemented, not
just documented.

Found one real gap while verifying: `BackfillWorkerTest` had **zero** test
coverage of the archive-publisher wiring itself — every existing test used the
short legacy constructor (`archivePublisher == null`), only exercising the no-op
path. Added two targeted tests: one confirming `archivePublisher.publishCandle`
is invoked with the correct persisted candle, job id, and chunk id, in the
correct order relative to the TimescaleDB write (via Mockito `InOrder`); one
confirming the archive publisher is **not** invoked when persistence fails for a
chunk. No production code changes were needed for G2 — the wiring itself was
already correct; only its test coverage was missing. Full Java suite after this
addition: 81 classes / 363 tests, 0 failures/errors, 1 pre-existing unrelated
Docker-gated skip.

Re-confirmed criterion #10 in §8 below remains correctly, honestly marked
BLOCKED (no live broker credentials) — not re-litigated further, since that
constraint is unchanged and already accurately documented.

### G3 update (later remediation phase) — verified, NO CHANGE NEEDED

Independently re-checked whether Iceberg small-file compaction is a genuinely
demonstrated operational need, per mandate instruction #12 ("do not implement
speculative Iceberg compaction ... without demonstrating the actual operational
requirement"). Findings:

- `IcebergCatalogBootstrap.bootstrapTable()` already uses day-level partitioning
  on `bucket_start_time` specifically chosen ("appropriate for time-series candle
  data at this volume - avoids the small-file explosion that per-instrument
  partitioning would cause") — a deliberate, already-implemented mitigation, not
  an oversight.
- No production write-volume data, operator complaint, or query-performance
  regression exists anywhere in this codebase or its docs to justify adding
  automated `RewriteDataFilesAction` compaction now. §7's existing statement
  ("out of scope ... flagged for a future phase once production write volume
  justifies it") remains accurate and was not contradicted by anything found.
- **Decision: NO CHANGE.** Implementing compaction now would be exactly the kind
  of speculative feature instruction #12 prohibits. This finding is correctly
  left unchanged; no code or test changes were made.

### G4 update (later remediation phase) — verified, NO CHANGE NEEDED

Re-verified the Flink deployment claims already documented in §2-§6 above against
the actual current repository state rather than re-trusting the prior narrative:
`flink-datalake/pom.xml` exists as an independently-built Maven module (confirmed
separate `groupId`/`artifactId`/dependency tree from the root Spring Boot `pom.xml`,
as the architecture requires given Flink's incompatible classloading model);
`IcebergCatalogBootstrap` constructs a real `JdbcCatalog` (Postgres-backed, not an
in-memory/mock catalog) and a real `S3FileIO` pointed at the Garage endpoint via
`s3.endpoint`/`s3.access-key-id`/`s3.secret-access-key` properties sourced from the
same `.env`-provisioned credentials convention fixed in §6's "genuine production-path
fix" (not a test-only workaround). No checkpoint-config, restart-behavior, or
credential-wiring defect was found that contradicts §6's existing claims. **Decision:
NO CHANGE** — this finding was already correctly verified in the original Phase 7
session; re-verification here found nothing to add or correct.

## 8. Acceptance criteria

| # | Criterion | Status |
|---|---|---|
| 1 | Historical records enter Kafka | **PASS** (direct production test; live backfill→archive flow is wired but its *source* — a real backfill run — remains BLOCKED per §7) |
| 2 | Flink consumes them | **PASS** |
| 3 | Parquet files are created | **PASS** — verified `PAR1` magic bytes + full typed schema readback |
| 4 | Iceberg commits snapshots | **PASS** — verified snapshot ID, `CommitSummary`, and catalog metadata-pointer advancement |
| 5 | Files are stored in Garage | **PASS** — verified via `aws s3 ls`/`cp` against the Garage endpoint |
| 6 | Data is read back from Iceberg | **PASS** — downloaded data file parsed with `pyarrow`, exact row match |
| 7 | Record reconciliation succeeds | **PASS** — 1 published → 1 committed → 1 read back |
| 8 | No silent data loss (including DLQ handling) | **PASS** — malformed record verified routed to DLQ with original bytes preserved, not dropped |
| 9 | Correct canonical identity / timestamps / schema version preserved | **PASS** — all fields including `schema_version`, `canonical_instrument_id` verified present and correct in the Parquet readback |
| 10 | Live end-to-end historical-provider-to-datalake acceptance | **BLOCKED** — no live broker credentials/sandbox access (see §7) |

## 9. Safe to mark Phase 7 COMPLETE

Yes, with the explicit BLOCKED exception in criterion 10 (consistent with how
Phases 2, 5, and 6 handled the same live-credentials constraint). Every component
that can be verified without live broker access has been verified with real
infrastructure (a real Flink cluster, a real Postgres-backed Iceberg catalog, a
real Garage object store) and real evidence (byte-level Parquet inspection,
Iceberg snapshot IDs, catalog metadata-pointer changes) — not mocks, not log
messages asserted in isolation, and not "the class exists" reasoning.

**STOP after Phase 7, per instruction. Awaiting explicit approval before Phase 8.**
