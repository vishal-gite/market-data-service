# Streaming Archive Job (`DataLakeArchiveJob`)

Source: `flink-datalake/src/main/java/com/marketdata/datalake/job/DataLakeArchiveJob.java`
(plus `RecordRouter`, `ArchiveRecordRowConverter`, `ArchiveRowTableSchema`,
`IcebergCatalogBootstrap`, `ArchiveRecordDeserializationSchema`, `DlqEventSerializationSchema`).

## 1. Purpose and isolation from the hot path

This is the **always-on streaming** job that archives historical candle data from Kafka
into the Iceberg table `historical.candles`. Per its class javadoc, it is "entirely
decoupled from the live S1 ingestion hot path": it only reads from Kafka and writes to
Iceberg/Kafka. Nothing in this job is in the synchronous path of live tick processing or
historical backfill chunk persistence — the main Spring module's
`HistoricalArchiveEventPublisher` publishes to the archive topic fire-and-forget *after*
the TimescaleDB write already succeeded.

## 2. Job graph / operators

```mermaid
flowchart LR
    K1[(Kafka: marketdata.historical.archive)] -->|KafkaSource\nEARLIEST on first run,\ncommitted offsets thereafter| SRC[historical-archive-kafka-source]
    SRC --> RR[RecordRouter\nvalidate-and-route\nProcessFunction]
    RR -->|main output: ArchiveCandleRecord| WM[assignTimestampsAndWatermarks\nbounded-out-of-orderness]
    RR -->|side output: DlqEvent\nRecordRouter.DLQ_TAG| DLQMAP[DLQ side output]
    WM --> ROW[map: ArchiveRecordRowConverter.toRow\nto-iceberg-row]
    ROW --> SINK[FlinkSink.forRow\n historical.candles]
    SINK --> ICE[(Iceberg table\nhistorical.candles)]
    ICE --> PARQ[Parquet data files]
    PARQ --> GAR[(Garage S3\nmarket-data-lake bucket)]
    DLQMAP --> KSINK[KafkaSink\nAT_LEAST_ONCE]
    KSINK --> K2[(Kafka: marketdata.historical.archive.dlq)]
```

Operator-by-operator, matching the source:

1. **Kafka source** (`historical-archive-kafka-source`): `KafkaSource<ParsedEnvelope>`,
   topic from `ARCHIVE_TOPIC` (default `marketdata.historical.archive`), consumer group
   `ARCHIVE_CONSUMER_GROUP` (default `flink-datalake-archive-job`), starting offsets
   `OffsetsInitializer.committedOffsets(EARLIEST)` (resumes from committed offsets if
   present, otherwise starts from the earliest available record), deserialized by
   `ArchiveRecordDeserializationSchema` into `ParsedEnvelope`. `WatermarkStrategy.noWatermarks()`
   is used at the source — watermarks are assigned later, after validation/routing.
2. **`RecordRouter`** (`validate-and-route`, a `ProcessFunction`): splits
   `ParsedEnvelope` into a main output of valid `ArchiveCandleRecord`s and a side output
   (`RecordRouter.DLQ_TAG`) of `DlqEvent`s for anything that failed independent
   re-validation — the job never "trusts the producer blindly".
3. **Watermark assignment**: `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofMinutes(maxOutOfOrdernessMinutes))`
   (`MAX_OUT_OF_ORDERNESS_MINUTES`, default 10), timestamp assigner extracts
   `record.getBucketStartTime().toEpochMilli()` — i.e. **event time is the candle's own
   bucket start**, not Kafka ingestion time.
4. **`to-iceberg-row`** (a `map`): `ArchiveRecordRowConverter::toRow` converts each
   `ArchiveCandleRecord` into a Flink `Row` in the exact column order of
   `ArchiveRowTableSchema.SCHEMA`/`HistoricalCandleIcebergSchema.SCHEMA` (schema
   consistency between these two classes is a documented invariant, enforced only by
   code review, not by a shared supertype).
5. **Iceberg sink**: `FlinkSink.forRow(rowStream, ArchiveRowTableSchema.SCHEMA).tableLoader(tableLoader).upsert(false).append()` —
   **append-only**, not upsert; every valid record becomes a new row (duplicate/stale
   handling for corrections happens later, in the bounded derivation job's
   `IcebergRowDeltaWriter` path, not here).
6. **DLQ sink**: `KafkaSink<DlqEvent>` to `ARCHIVE_DLQ_TOPIC` (default
   `marketdata.historical.archive.dlq`), `DeliveryGuarantee.AT_LEAST_ONCE`.

## 3. Parallelism

The job does **not** call `setParallelism(...)` anywhere in `DataLakeArchiveJob.main()`
— it runs at the Flink cluster's configured default parallelism (the `docker-compose.yml`
cluster configures `taskmanager.numberOfTaskSlots: 2` per task manager; actual operator
parallelism is therefore bounded by the cluster's total available slots at submission
time, not pinned by this job's code).

## 4. Checkpointing configuration

| Setting | Value | Source |
|---|---|---|
| Mode | `EXACTLY_ONCE` | `streamEnv.enableCheckpointing(checkpointIntervalMs, CheckpointingMode.EXACTLY_ONCE)` |
| Interval | `CHECKPOINT_INTERVAL_MS` env var, default `60000` (60s) | `docker-compose.yml` also sets `CHECKPOINT_INTERVAL_MS: "60000"` explicitly for the submit container |
| Min pause between checkpoints | `checkpointIntervalMs / 2` (30s at default) | avoids overlapping checkpoints saturating I/O |
| Checkpoint timeout | `checkpointIntervalMs * 5` (300s at default) | |
| Tolerable consecutive checkpoint failures | `3` | |
| Externalized checkpoint retention | `RETAIN_ON_CANCELLATION` | checkpoints survive a manual job cancellation, supporting restart from the last good checkpoint |
| Restart strategy | `RestartStrategies.fixedDelayRestart(5, 30s)` | bounded — a persistently failing job stops retrying after 5 attempts rather than masking an operational issue forever |
| Checkpoint storage | `state.checkpoints.dir: file:///opt/flink/checkpoints` (`docker-compose.yml` `FLINK_PROPERTIES`) | local filesystem inside the TaskManager/JobManager containers, backed by the `flink-checkpoint-data` named volume — **not** Garage/S3 |

## 5. Parquet writing, Iceberg commit, and Garage storage

The `FlinkSink.forRow(...)` Iceberg sink writes Parquet data files (Iceberg's default
file format for this table — see `ICEBERG_TABLE_DESIGN.md`) through the table's
configured `S3FileIO`, whose `s3.endpoint`/credentials point at the Garage container
(`http://garage:3900` in `docker-compose.yml`). Each checkpoint commit by the Iceberg
Flink sink produces a new Iceberg **snapshot** appending the newly written data files —
this is the standard Iceberg-Flink-connector behavior of committing on checkpoint
boundaries, which is also why `IcebergCompactionJob` exists: uncompacted, this pattern
accumulates one small Parquet file (or more) per checkpoint interval per active
partition indefinitely (documented as Risk R10 in
`docs/archive/service-1-audit/ARCHITECTURAL_GAPS_AND_RISK_REGISTER.md`, referenced directly in
`IcebergCompactionJob`'s class javadoc). See `GARAGE_STORAGE.md` for bucket/credential
details and `ICEBERG_TABLE_DESIGN.md` for the compaction job that addresses this.

## 6. Catalog bootstrap at startup

Before building the streaming graph, `main()` creates a short-lived, direct
`JdbcCatalog` connection (`IcebergCatalogBootstrap.createCatalog`) and calls
`IcebergCatalogBootstrap.bootstrapTable(...)` to create the `historical` namespace and
`historical.candles` table **if absent**, or load the existing table otherwise — this
bootstrap connection is separate from the per-task-manager `CatalogLoader` that the
Iceberg sink itself uses inside the distributed job graph (`CatalogLoader` is
serializable and re-opens its own catalog connection on each task manager; a raw
`JdbcCatalog` instance is not serializable and cannot cross the cluster boundary).

## 7. Independence from `DatasetDerivationJob`

`DataLakeArchiveJob` writes only `candle_interval='1m'` archive rows (the live
archive-topic payload is always 1-minute candles per the upstream producer contract).
The derivation of 3m/5m/10m/15m/30m/1h/1d timeframes from this archived 1-minute data is
performed entirely by the separate, bounded `DatasetDerivationJob` — see
`BOUNDED_DERIVATION_JOB.md`. The two jobs run on the same session cluster but are
functionally and operationally independent (separate job submissions, separate restart
strategies, no shared Flink state).

## 8. Verified vs. not independently re-verified

**Verified via real runtime evidence this session**: the Flink cluster itself was
confirmed live (`GET /overview` → `{"taskmanagers":1,"slots-total":2,...}`), and Garage
was confirmed healthy with a completed internal table sync
(`docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md`). The `flink-datalake` module's own
test suite passed 68/68 at the last full run per the same evidence summary.

**Not independently re-verified in this documentation pass**: a live, populated run of
`DataLakeArchiveJob` itself (as opposed to `DatasetDerivationJob`, which *was* exercised
against the live cluster this session) consuming real Kafka archive-topic traffic and
committing a populated (non-empty) Iceberg snapshot was not exercised in the evidence
gathered this session — the evidence summary explicitly states "no populated-data
(non-empty-result) derivation run... has been executed against the live cluster" and
does not separately claim a populated archive-job run either. Checkpoint-recovery
behavior under a simulated TaskManager failure is explicitly listed as unverified in
`docs/archive/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md` §4.
