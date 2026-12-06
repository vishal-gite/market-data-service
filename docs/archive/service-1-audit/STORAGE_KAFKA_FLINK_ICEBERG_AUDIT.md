# Service 1 — Storage, Kafka, Flink & Iceberg Audit (Deliverable H)

> **Read-only audit. No files were modified outside `docs\service-1-audit\`.**
> Evidence labels: `VERIFIED_IN_SOURCE`, `DOCUMENTED_NOT_LIVE_VERIFIED`,
> `TEST_VERIFIED`, `BLOCKED`, `INFERRED`, `RECOMMENDED`. No throughput/latency
> figure in this document is a measured result — this environment has no running
> system. Where prior Phase 1/2 facts are reused (Kite 3 req/s default historical
> rate limit, Dhan 0–5 req/s, 60-day backfill chunking, etc.), they are cited from
> `docs\HISTORICAL_PERFORMANCE_AND_SCALE_MODEL.md` /
> `docs\HISTORICAL_STORAGE_AND_VOLUME_VALIDATION.md` rather than re-derived.

---

## 1. PostgreSQL / TimescaleDB

### 1.1 Hypertables (`VERIFIED_IN_SOURCE`, grepped `create_hypertable` across all migrations)

Exactly two hypertables exist, both created in `V1__initial_schema.sql`:

```sql
SELECT create_hypertable('market_ticks', 'time', if_not_exists => TRUE);
SELECT create_hypertable('market_candles_1m', 'bucket', if_not_exists => TRUE);
```

- `market_ticks`: primary key `(time, instrument_token, tick_id)` — a `tick_id
  UUID` was added (and the PK widened from `(time, instrument_token)`) to
  "preserve multiple updates within the same second" per the migration's own
  comment — i.e. the schema explicitly anticipates and tolerates sub-second
  multi-update bursts rather than silently losing same-second ticks to a PK
  collision.
- `market_candles_1m`: primary key `(bucket, instrument_token, timeframe)` — one
  physical table stores all three timeframes (1m/5m/15m), distinguished by the
  `timeframe` column (not three separate hypertables, despite the table name
  suggesting "1m" only).

### 1.2 Compression policy (`VERIFIED_IN_SOURCE`, `V2__market_candles.sql`)

```sql
ALTER TABLE market_ticks SET (
    timescaledb.compress = true,
    timescaledb.compress_segmentby = 'instrument_token',
    timescaledb.compress_orderby = 'time DESC'
);
ALTER TABLE market_candles_1m SET (
    timescaledb.compress = true,
    timescaledb.compress_segmentby = 'instrument_token',
    timescaledb.compress_orderby = 'bucket DESC'
);
```
**Important gap:** this only **enables** compression as a hypertable property
(`timescaledb.compress = true`) — it does **not** add a `compress_chunk_policy`
/ `add_compression_policy(...)` scheduled job anywhere in the migrations
(`VERIFIED_IN_SOURCE` — grepped all 12 migration files for `compress`; only the
two `ALTER TABLE ... SET (timescaledb.compress...)` statements above exist, no
`add_compression_policy` call). **This means TimescaleDB will not automatically
compress aged chunks** — compression must be triggered manually (or a policy
must be added later) for this setting to have any storage-reduction effect.
This is a real, unaddressed gap, not merely a theoretical one.

### 1.3 Retention policy (`VERIFIED_IN_SOURCE`, `V12__tick_canonical_identity_and_retention.sql`)

```sql
PERFORM add_retention_policy('market_ticks', INTERVAL '90 days');
```
A genuine, idempotency-guarded (checked against `timescaledb_information.jobs`
before adding) retention policy exists for `market_ticks` only — ticks older
than 90 days are dropped. **`market_candles_1m` has no retention policy** —
candles are the durable long-term record per the migration's own comment
("OHLC candles in `market_candles_1m` are the durable long-term record"), so
this is a deliberate asymmetry, not an oversight.

### 1.4 Indexing strategy (`VERIFIED_IN_SOURCE`, across migrations; no `@Index`/JPA
annotations exist anywhere — this is a plain JDBC/`NamedParameterJdbcTemplate`
codebase, not JPA/Hibernate, so all indexing is raw SQL)

| Index | Table | Columns | Purpose (inferred from naming/usage) |
|---|---|---|---|
| `market_candles_1m_token_bucket_idx` | `market_candles_1m` | `(instrument_token, bucket DESC)` | Per-instrument candle range scans |
| `market_candles_1m_source_token_bucket_idx` | `market_candles_1m` | `(data_source, instrument_token, bucket DESC)` | `HistoricalCoverage`/backfill-precedence queries filtering by LIVE vs HISTORICAL |
| `market_ticks_canonical_time_idx` | `market_ticks` | `(canonical_instrument_id, time DESC)` **partial**, `WHERE canonical_instrument_id IS NOT NULL` | Cross-provider/canonical-id lookups without indexing the (currently majority) unmapped rows |
| `candle_corrections_token_bucket_idx` | `candle_corrections` | `(instrument_token, bucket_start DESC)` | Correction-history lookups |
| `historical_chunk_executions_job_window_uidx` | `historical_chunk_executions` | `(job_id, chunk_start_time, chunk_end_time)` unique | Backfill chunk idempotency (`ON CONFLICT` target) |
| `derivative_contracts_backfill_discovery_idx` | `derivative_contracts` | `(upper(underlying), expiry_date, strike_price, option_type, instrument_token, version_id)` | Backfill instrument discovery by contract spec |
| `exchange_indices_backfill_symbol_idx` / `_name_idx` | `exchange_instruments` | partial, `WHERE instrument_type = 'INDEX'` | Index-instrument lookup by symbol/name during backfill |

**Explicit index-minimalism discipline documented in code:** the `V12` migration
comment states the mandate "explicitly warns against excessive indexing/write
amplification on a high-volume hypertable," and only one new index was added for
that migration. This indicates indexing additions on `market_ticks` (the
highest-volume table) are treated as a deliberate cost/benefit decision, not
reflexive.

### 1.5 Connection pool (HikariCP) config (`VERIFIED_IN_SOURCE`, `application.yml`)

```yaml
spring.datasource.hikari:
  maximum-pool-size: 25
  minimum-idle: 10
  idle-timeout: 300000       # 5 min
  max-lifetime: 1200000      # 20 min
  validation-timeout: 3000   # 3 s
  connection-timeout: 5000   # 5 s
  pool-name: MDS-HikariCP
  data-source-properties:
    reWriteBatchedInserts: true
    cachePrepStmts: true
    prepStmtCacheSize: 250
    prepStmtCacheSqlLimit: 2048
    useServerPrepStmts: true
```
A documented in-line comment explains a real prior production bug ("E2 fix"):
`connection-timeout` was previously 20000ms and **silently ignored** because
`DataSourceConfig` built the pool from a hand-coded `HikariConfig` instead of
binding this YAML prefix; now that the prefix is actually bound, timeout was
also *lowered* to 5s specifically so `AsyncTimescaleBatchWriter`'s batch flush
fails over to the disk-spool path faster during a DB outage rather than
blocking up to 20s per attempt. This is a genuine config/behavior history fact,
not speculation. **Single pool** — there is no second, separately-sized
HikariCP pool for historical/backfill workloads (see §7).

### 1.6 Other schema facts worth noting
- `V12` deliberately adds `canonical_instrument_id` as **nullable, no FK** on
  `market_ticks` — an explicit, documented trade-off to avoid FK-lookup latency
  on the ingestion hot path (quoted rationale: "an FK lookup/constraint-check on
  every batch insert would add write-path latency and lock contention").
- `V7` relaxes `open_interest` to nullable on `market_candles_1m` (originally
  `NOT NULL` in `V1`) — accommodates historical-backfill candles for
  instruments without OI (e.g. equities/underlyings).

---

## 2. Redis

### 2.1 Connection config (`VERIFIED_IN_SOURCE`, `RedisConfig` + `application.yml`)

- Client: Lettuce, pooled via `LettucePoolingClientConfiguration` —
  `GenericObjectPoolConfig`: `maxTotal=32`, `maxIdle=16`, `minIdle=4`.
- `commandTimeout = 2000ms` (matches `spring.data.redis.timeout: 2000ms` in YAML,
  though `RedisConfig` hard-codes its own `Duration.ofMillis(2000)` rather than
  binding that YAML property — both currently agree at 2000ms, but a future edit
  to one without the other would silently diverge; `INFERRED` risk, not a bug
  today).
- Serialization: `StringRedisSerializer` for keys, `GenericJackson2JsonRedisSerializer`
  (JSON, type-metadata-embedded) for values.
- Password-protected (`redis_password` in dev `.env`/`docker-compose.yml`
  requires `REDIS_PASSWORD` to be set, no silent default in compose).

### 2.2 Usage — what Redis is actually used for (`VERIFIED_IN_SOURCE`)

**Single confirmed use site:** `com.marketdata.persistence.writer.RedisQuoteCacheWriter`
— a **latest-quote-per-instrument cache** (L1 in-process `ConcurrentHashMap` +
L2 Redis), **not** a dedup cache and **not** used by the quality/deduplication
package (`TickDeduplicator`'s dedup state is a separate, in-process-only
`ConcurrentHashMap`, confirmed in §2.6 of the companion quality-and-accuracy
audit — Redis plays no role in tick deduplication).

- **Key scheme:** `mds:quote:<canonicalInstrumentId>` when a canonical id is
  resolvable, else `mds:quote:token:<rawInstrumentToken>` (fallback). A parallel
  `...:ts` key stores just the epoch-millis timestamp for the CAS check.
- **Data structure:** plain Redis `STRING` keys (`SET`/`GET`), not a Hash/Sorted
  Set/Stream — the "CAS" semantics are implemented via a custom **Lua script**
  (`EVAL`) doing an atomic GET-compare-SET across the two keys in one round trip,
  specifically to avoid split read-compare-write races under concurrent writers.
- **TTL:** `QUOTE_TTL = Duration.ofHours(18)` — applied to both the timestamp key
  and the data key via the Lua script's `SET ... EX`.
- **Purpose:** serves `getLatestQuote(instrumentToken)` reads (token-only lookup;
  per-code comment, a canonical-id-only cached entry is **not reachable** by this
  token-based read path unless it's already warm in L1 — "no caller today" for a
  canonical-id-aware L2 lookup, a documented, currently-unused code path).
- **Failure handling:** Redis writes are dispatched asynchronously on the shared
  virtual-thread executor (`AsyncConfig.virtualThreadExecutor`) — a Redis outage
  degrades to "L1-only, stale L2," never blocks tick ingestion; failures are
  metered (`incrementRedisQuoteWriteFailures`) and log-throttled (30s).
- **No other Redis usage found** in `src/main` (`VERIFIED_IN_SOURCE` — the only
  files referencing `RedisTemplate`/`redis.core` are `RedisQuoteCacheWriter`,
  `RedisConfig`, and `NumericTraceIdAllocator`).
- `NumericTraceIdAllocator` (observability tracing) — not inspected in full
  detail in this audit beyond its name match; it is a tracing-id allocator, not
  a market-data cache, and is out of scope for the storage/Kafka/Flink review.

---

## 3. Kafka

### 3.1 Topic names (`VERIFIED_IN_SOURCE`, `application.yml` `marketdata.topics.*`
+ `KafkaTopicProperties`)

| Logical name | Actual topic string |
|---|---|
| `normalized-ticks` | `marketdata.ticks.normalized` |
| `candles-1m` | `marketdata.candles.1m` |
| `candles-5m` | `marketdata.candles.5m` |
| `candles-15m` | `marketdata.candles.15m` |
| `candles-corrected` | `marketdata.candles.corrected` |
| `quality-dlq` | `marketdata.quality.dlq` |
| `system-events` | `marketdata.system.events` |
| `historical-archive` (default, Phase 7) | `marketdata.historical.archive` |
| `historical-archive-dlq` (default, Phase 7) | `marketdata.historical.archive.dlq` |

### 3.2 Partition key strategy (`VERIFIED_IN_SOURCE` — confirms Phase 1 finding)

`com.marketdata.publishing.kafka.PartitionKeyResolver.resolve(...)` is the
**single source of truth** for every publisher in the Java path: returns the
`canonicalInstrumentId` from `EventMetadata` when resolvable, else falls back to
a **provider-qualified raw token** (`"kite:" + instrumentToken` — the prefix is
hard-coded to `kite` today because, per the class's own Javadoc, every current
caller is fed exclusively by the Kite Java decode path; Dhan/Angel One frames
are decoded and published entirely by the separate Rust sidecar and never reach
this resolver). A fallback increments a metric
(`metrics.recordCanonicalIdFallback()`) and logs a warning — explicitly treated
as a visible, alertable, non-steady-state condition, not silently accepted.
`KafkaDlqQuarantineHandler` also uses this same resolver for DLQ partitioning.

### 3.3 Serialization format (`VERIFIED_IN_SOURCE`)

**Plain JSON**, via Spring Kafka's `JsonSerializer` (Jackson-backed) —
confirmed in both `application.yml` (`value-serializer:
org.springframework.kafka.support.serializer.JsonSerializer`) and
`KafkaProducerConfig`'s two producer factories. **No Avro, no Protobuf, no
Confluent/Apicurio Schema Registry integration anywhere in this module**
(`VERIFIED_IN_SOURCE` — no `io.confluent`/`avro`/`protobuf` dependency or
serializer class exists in `pom.xml` or `com.marketdata.publishing.serializer.*`).
`MarketEventSerializer<T>` is a thin in-process interface
(`getContentType()` + Kafka's `Serializer<T>`) wrapping the same JSON approach,
not a schema-registry client.

### 3.4 Schema evolution approach (`VERIFIED_IN_SOURCE`)

`com.marketdata.publishing.schema.MarketEventSchemaRegistry` is an **in-process,
hard-coded `ConcurrentHashMap<EventType, SchemaVersion>`** (not a networked
registry service) seeded at construction with one `SchemaVersion(1,0,0)` entry
per `EventType` (TICK_NORMALIZED, CANDLE_ONE_MINUTE/FIVE_MINUTE/FIFTEEN_MINUTE/
HIGHER_TIMEFRAME, CANDLE_CORRECTED, SYSTEM_MARKET_STATE, QUALITY_QUARANTINE).
`validateOrThrow(envelope)` rejects (a) any event type with no registered schema
and (b) any envelope whose `metadata.schemaVersion()` doesn't match the
registered **major** version. This is **versioned-DTO discipline enforced by a
code-level major-version gate**, not a true schema-registry with compatibility
modes (BACKWARD/FORWARD/FULL) or schema-file storage — every schema is
currently version `1.0.0` with no evolution history to audit yet. The Flink
job's `flink-datalake/.../model/ArchiveCandleRecord`/`ArchiveRecordValidator`
independently re-checks `schemaVersion <= 1` (rejecting both non-positive and
`>1` versions), i.e. the archive-side consumer is hard-pinned to schema version
1 and would reject (DLQ) any record from a hypothetical future schema bump
until the Flink job itself is updated — a real forward-compatibility gap if
schema versions are ever incremented without updating this job in lockstep
(`INFERRED` risk from reading both sides of the schema-version check).

### 3.5 Producer configuration — two distinct producer factories (`VERIFIED_IN_SOURCE`,
`KafkaProducerConfig`)

| | `tickProducerFactory` (primary, `tickKafkaTemplate`) | `durableProducerFactory` (`durableKafkaTemplate`) |
|---|---|---|
| Used for | High-volume tick/live-candle streaming | Finalized candles + critical system events (also used by `KafkaDlqQuarantineHandler` for the quality DLQ) |
| `acks` | `all` | `all` |
| `enable.idempotence` | `true` | `true` |
| `retries` | `Integer.MAX_VALUE` | `Integer.MAX_VALUE` |
| `batch.size` | 65536 (64 KB) | not explicitly set (inherits Spring Boot/Kafka client default, 16384 bytes, unless overridden by `spring.kafka.producer.batch-size: 65536` in `application.yml`'s base `spring.kafka.producer.*` block, which `externallyConfiguredBaseProperties()` does merge in — so effectively 65536 for both, `VERIFIED_IN_SOURCE` via the merge-then-override order) |
| `linger.ms` | 5 | not explicitly set (inherits base `linger-ms: 5` from `application.yml`) |
| `compression.type` | `snappy` | `zstd` |
| `max.in.flight.requests.per.connection` | 5 | 1 |
| `delivery.timeout.ms` | 30,000 | 60,000 |
| `request.timeout.ms` | 10,000 | 20,000 |
| `buffer.memory` | 67,108,864 (64 MB) | not explicitly set (base default applies) |

A documented in-code history note ("G8 fix") explains that `enable.idempotence=true`
requires `acks=all` (a hard Kafka client requirement, not a style choice), and
that this is latency-equivalent to the prior `acks=1` setting specifically
because every topic here is created with replication factor 1
(`KafkaTopicConfig`, `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR`/compose single-broker
setup) — i.e. there is no actual extra replica to wait for in this topology.
**This is a config fact that will change in behavior if replication factor is
ever raised** (the code comment itself flags this as a revisit trigger).

`spring.kafka.producer.key-serializer`/`value-serializer` in `application.yml`'s
base `spring.kafka.*` block (`StringSerializer`/`JsonSerializer`, `acks: 1`,
`batch-size: 65536`, `linger-ms: 5`, `compression-type: snappy`) are
**documented in a code comment as superseded**: "acks/idempotence/retries/
batching/compression/in-flight/timeout settings above remain hard-coded in
`KafkaProducerConfig` and always take precedence over this section" — i.e. the
YAML block is effectively dead/overridden configuration for those specific
keys, kept only for the security/SASL/SSL passthrough it also provides. This is
worth flagging precisely because a reader of `application.yml` alone (without
reading `KafkaProducerConfig`) would be misled about the actual `acks`/
`batch-size` values in effect.

### 3.6 Circuit breaker (`VERIFIED_IN_SOURCE`, `PublisherCircuitBreaker`)

Classic 3-state (CLOSED/OPEN/HALF_OPEN) breaker, **consecutive-failure-count**
based (not a rolling error-rate window):
- `failure-threshold` (default 50 consecutive failures) trips CLOSED→OPEN.
- `recovery-timeout-ms` (default 10,000ms) gates OPEN→HALF_OPEN probe transition.
- A single success in HALF_OPEN resets to CLOSED; a failure in HALF_OPEN
  re-trips to OPEN.
- Lock-free, `AtomicReference`/`AtomicInteger`-based — no external dependency
  (e.g. Resilience4j) is used; this is a custom, minimal implementation.

### 3.7 DLQ / fallback spooling (`VERIFIED_IN_SOURCE`, `FallbackDiskSpooler` +
`PublishingDlqHandler` + `KafkaDlqQuarantineHandler`)

Two conceptually distinct "DLQ" mechanisms exist and must not be conflated:
1. **Quality DLQ** (§2.7/§4 of the companion accuracy audit) — a **Kafka topic**
   (`marketdata.quality.dlq`) that receives quarantined (bad-data) ticks, with
   disk-spool as a fallback if the Kafka publish itself fails.
2. **Publishing fallback spool** (`PublishingDlqHandler`/`FallbackDiskSpooler`) —
   a **local-disk** last-resort spool for *any* market event (ticks, candles,
   system events) whose Kafka publish failed for operational reasons (broker
   down, circuit breaker open), independent of data quality. Each append does
   an explicit `fsync` (`FileDescriptor.sync()`) before returning success,
   explicitly modeled on the Rust sidecar's own `DiskSpool::append` behavior
   (`file.sync_all()`), so a successful spool write is a genuine durability
   claim, not a buffered-OS-write illusion.
- **Both paths share the same honesty discipline**: if the disk spool itself
  then fails (disk full, permission error), the failure is **never swallowed**
  — it is recorded as a critical metric (`recordSpoolWriteFailure()`) and
  logged at `ERROR` with an explicit "LOST" / "no remaining durability path"
  statement in the log message, and (for `PublishingDlqHandler`) re-thrown to
  the caller rather than appearing recovered.
- **Known limitation, documented in code**: `SpoolReplayEngine` does not
  currently increment retry/failure metadata on each failed replay of an
  already-spooled record (flagged as explicit follow-up work, not silently
  omitted).
- Default spool directories: `marketdata.publishing.fallback-spool-dir:/tmp/marketdata-spool`
  (overridden in `docker-compose.yml` to the named volume `kafka-spool-data`
  mounted at `/tmp/marketdata-spool`, so it is **not actually ephemeral
  container `/tmp`** in the compose deployment — persisted via a Docker
  volume — but the Java default literal itself is `/tmp/...`, worth flagging
  for any deployment that runs the jar directly without the compose volume mapping).

---

## 4. Flink (`flink-datalake/`)

### 4.1 Job definition (`VERIFIED_IN_SOURCE`, `DataLakeArchiveJob.java`)

Single job, `com.marketdata.datalake.job.DataLakeArchiveJob`:
```
Kafka (marketdata.historical.archive)
  -> ArchiveRecordDeserializationSchema (parse)
  -> RecordRouter (independent re-validation via ArchiveRecordValidator; valid -> main output, invalid -> DLQ side output)
  -> watermark assignment (bounded-out-of-orderness on bucket_start_time)
  -> map to Flink Row (ArchiveRecordRowConverter)
  -> Iceberg FlinkSink.forRow(...).append()  [upsert(false) — append-only, never UPSERT]
  -> DLQ side output -> KafkaSink -> marketdata.historical.archive.dlq
```
- **Entirely decoupled from the live ingestion path** — reads only from Kafka,
  writes only to Iceberg/Kafka; the job's own Javadoc states this explicitly
  and cites `HistoricalArchiveEventPublisher` as publishing fire-and-forget only
  after the TimescaleDB write already succeeded (so a Flink-side outage cannot
  block or slow live/historical TimescaleDB writes).
- **Independent re-validation, not blind trust:** `ArchiveRecordValidator`
  re-checks schema version (1 only), required identity/provenance fields
  (canonical id, provider, token, exchange/segment/symbol, interval,
  bucket bounds, source job/chunk id, record id), non-negative OHLC/volume/OI,
  and the **same OHLC structural invariant** as the Java-side
  `DefaultCandleIntegrityValidator` (`high >= max(open,close,low)`,
  `low <= min(open,close)`) — explicitly described in its Javadoc as "does not
  trust the upstream Java producer," because a record could arrive corrupted in
  transit even if the S1-side constructor already enforced the invariant.

### 4.2 Parallelism config (`VERIFIED_IN_SOURCE` absence)

**No explicit `setParallelism(...)` call anywhere in `DataLakeArchiveJob` or any
other Flink job class** (`VERIFIED_IN_SOURCE` — grepped the whole repository for
`setParallelism`, zero matches). The job therefore runs at **Flink's default
parallelism**, which — absent a `parallelism.default` cluster property (also not
set in `docker-compose.yml`'s `FLINK_PROPERTIES` block, which only sets
`jobmanager.rpc.address`, `taskmanager.numberOfTaskSlots: 2`, and
`state.checkpoints.dir`) — defaults to **1** per Flink's own documented
behavior. With `taskmanager.numberOfTaskSlots: 2` available but no parallelism
configured above 1, this job will use a single slot on one task manager; the
second slot and the second `flink-taskmanager`-capable concurrency is unused
capacity for this specific job as currently submitted. **This is a real,
unaddressed scale-limiting configuration gap** (`VERIFIED_IN_SOURCE` the absence,
`INFERRED` the practical consequence).

### 4.3 Checkpointing config (`VERIFIED_IN_SOURCE`)

```java
streamEnv.enableCheckpointing(checkpointIntervalMs, CheckpointingMode.EXACTLY_ONCE);
checkpointConfig.setMinPauseBetweenCheckpoints(checkpointIntervalMs / 2);
checkpointConfig.setCheckpointTimeout(checkpointIntervalMs * 5);
checkpointConfig.setTolerableCheckpointFailureNumber(3);
checkpointConfig.setExternalizedCheckpointCleanup(RETAIN_ON_CANCELLATION);
streamEnv.setRestartStrategy(RestartStrategies.fixedDelayRestart(5, 30s));
```
`CHECKPOINT_INTERVAL_MS` is an env var, defaulted (both in code and in the
compose job-submit service) to **60,000ms (60s)** — this is also the trigger
interval at which Iceberg commits new Parquet files/snapshots (Iceberg's
`FlinkSink` commits on checkpoint boundaries, so **the checkpoint interval is,
in effect, the file-write/commit cadence**, answering the task's question about
"what interval/trigger it uses to write Parquet files": **checkpoint-triggered,
every 60s by default**, not a separate timer). `EXACTLY_ONCE` mode +
checkpoint-boundary commits is the mechanism providing Iceberg's exactly-once
write guarantee here. Restart strategy is bounded (5 attempts, 30s delay) rather
than infinite — a persistently failing job surfaces as failed rather than
retrying forever and masking an operational issue (explicit code comment).

### 4.4 What it reads/writes, concretely

- **Reads:** `marketdata.historical.archive` Kafka topic only (not the live
  normalized-ticks or candle topics) — this job is scoped to the **historical
  backfill archive path**, not live-tick archival. There is no evidence in this
  repository of a second Flink job (or a configured second source) consuming
  live candles/ticks into the data lake; only the historical-archive topic is wired.
- **Writes:** Iceberg table `historical.candles` (JDBC catalog, Postgres-backed
  — reusing the same Postgres instance as the main app under the separate
  `iceberg_catalog` database per `docker-compose.yml`'s
  `ICEBERG_JDBC_URI: jdbc:postgresql://postgres:5432/iceberg_catalog`), backed
  by Garage (S3-compatible) object storage via `S3FileIO`.

---

## 5. Iceberg

### 5.1 Table/partition-spec definition (`VERIFIED_IN_SOURCE`,
`HistoricalCandleIcebergSchema` + `IcebergCatalogBootstrap`)

- **Namespace.table:** `historical.candles`.
- **Catalog type:** `JdbcCatalog` (not Hive metastore, not a REST catalog) —
  chosen explicitly (per code Javadoc) because it works against any JDBC DB:
  Postgres in production, H2 in-memory for tests.
- **Partition spec:** `PartitionSpec.builderFor(SCHEMA).day("bucket_start_time").build()`
  — **daily partitioning only** (not per-instrument, not per-exchange/segment).
  The code comment explicitly justifies this: "avoids the small-file explosion
  that per-instrument partitioning would cause, while keeping time-range
  queries/compaction cheap" — a deliberate, reasoned choice, not an oversight.
- **Schema (20 fields):** `record_id`, `canonical_instrument_id`, `provider`,
  `provider_instrument_token`, `exchange`, `segment`, `trading_symbol`,
  `candle_interval`, `bucket_start_time`/`bucket_end_time` (both
  `timestamptz`), `open/high/low/close` (`decimal(18,4)` — BigDecimal
  end-to-end, explicitly never floating point per the "no floating point for
  financial prices" platform-wide rule cited in the class Javadoc), `volume`
  (long, required), `open_interest` (long, **optional** — nullable for
  underlyings/equities with no OI), `source_job_id`/`source_chunk_id` (full
  backfill-job/chunk traceability for every archived record — i.e. a historical
  provenance/auditability guarantee at the Iceberg layer, not just the
  TimescaleDB layer), `ingested_at`, `schema_version`.
- **Idempotent bootstrap:** creates namespace/table only if absent; otherwise
  loads the existing table (schema/partition changes would need to be applied
  deliberately via `UpdateSchema`/`UpdatePartitionSpec`, not by drop/recreate —
  no such migration path is implemented yet, `VERIFIED_IN_SOURCE` absence, i.e.
  an Iceberg schema change today would require manual intervention, not an
  automated migration).

### 5.2 Snapshot / commit strategy

Commits happen at Flink checkpoint boundaries (§4.3) — every 60s by default,
in `append` mode (`upsert(false)`), meaning **every committed micro-batch is a
new Iceberg snapshot** containing the rows processed since the last checkpoint.
At a 60s cadence this means **up to 1,440 Iceberg snapshots/day** if the job
runs continuously, each snapshot's data file(s) sized by however many archive
records flowed through Kafka in that 60s window — which, per the historical
backfill's own batch size (`marketdata.historical.backfill.batch-size: 50`
candles/request, `max-concurrent-requests: 2`), is likely to be a **small
number of rows per checkpoint during normal backfill operation**, not a
continuous high-rate stream (historical archival only happens when a backfill
job is actively running, not continuously like live ticks).

### 5.3 Compaction (`VERIFIED_IN_SOURCE` absence)

**No compaction job exists.** Grepped the entire repository (`flink-datalake/`
and `src/main`) for `compact`/`rewriteDataFiles` — **zero matches** beyond
documentation mentions in prior-phase `docs/*.md` files (which discuss the
concept, not an implementation) and the one source-code comment in
`IcebergCatalogBootstrap` explaining *why daily partitioning was chosen to
reduce* the small-file problem — but choosing a coarser partition spec is not
equivalent to an active compaction job (e.g. Iceberg's `rewriteDataFiles`
action, Spark/Flink `MaintenanceCommand`, or a scheduled periodic compaction
job). **This is a confirmed, unaddressed risk**, explicitly answering task item 8.

---

## 6. Object storage (Garage / S3-compatible)

### 6.1 Connection config (`VERIFIED_IN_SOURCE`, `docker-compose.yml` + `IcebergBootstrapConfig`)

- **Image:** `dxflrs/garage:v1.0.1` — explicitly chosen (per a detailed compose
  comment) because MinIO's community image was withdrawn from public registries
  in 2025 behind a commercial license; Garage is Apache-2.0 and implements the
  needed S3 API surface (PutObject/GetObject/ListObjects/multipart).
- **Ports:** S3 API on `3900`, admin API on `3903`, both bound to `127.0.0.1`
  only in compose (not exposed beyond localhost by default).
- **Config file:** `infra/garage/garage.toml` (mounted read-only into the
  container) — not read in full in this audit beyond its referenced
  `s3_region: garage-local` value (matches `AWS_REGION: garage-local` set on
  both the Flink job-manager/task-manager and the job-submit container).
- **Credentials:** `DATALAKE_S3_ACCESS_KEY_ID`/`DATALAKE_S3_SECRET_ACCESS_KEY`,
  required (`:?` compose syntax — fails fast if unset, no silent default).
- **Client-side compatibility fix, documented in compose comments:** AWS SDK v2
  2.25+ defaults to trailing-checksum streaming uploads
  (`STREAMING-UNSIGNED-PAYLOAD-TRAILER`) which Garage v1.0.1 rejects with
  "Invalid content sha256 hash" — worked around via
  `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` /
  `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` on all three
  Flink-side containers. This is a genuine, previously-encountered
  compatibility issue captured as an explicit environment-variable workaround,
  not a hypothetical concern.
- **Persistence:** `garage-meta-data` and `garage-object-data` named Docker
  volumes for metadata and object bytes respectively.

### 6.2 Bucket / path layout (`VERIFIED_IN_SOURCE` + `DOCUMENTED_NOT_LIVE_VERIFIED`)

- **Warehouse root:** `ICEBERG_WAREHOUSE: s3://${DATALAKE_S3_BUCKET:-market-data-lake}/warehouse`
  — bucket name defaults to `market-data-lake`, overridable via env.
- **Below `warehouse/`:** Iceberg's `JdbcCatalog` + `S3FileIO` manage the actual
  object key layout internally (namespace/table/data+metadata subpaths,
  Iceberg's own convention) — this repository does not hand-roll a custom path
  scheme; it is **delegated entirely to Iceberg's own JdbcCatalog/S3FileIO path
  generation**, which this audit did not separately re-derive byte-for-byte
  (`BLOCKED` — would require actually running the catalog against a live bucket
  to observe the real generated key layout; not fabricated here).

---

## 7. Resource isolation between live and historical workloads

`VERIFIED_IN_SOURCE` — a **mixed picture**: thread-pool-level isolation exists
in several places, but the two lowest-level shared infrastructure resources
(the Postgres connection pool and the Redis connection pool) are **not**
separately partitioned between live and historical traffic.

### 7.1 Isolated (separate pools/executors)

| Resource | Live-tick path | Historical-backfill path |
|---|---|---|
| Decode/dispatch executor | `IngestionPipeline`: 1 dedicated single-thread `ExecutorService` (max OS priority) for the FIFO decode dispatcher | N/A (backfill doesn't decode live binary packets) |
| Per-instrument ordering lanes | `InstrumentPartitionRouter`: `marketdata.ingestion.worker-threads: 4` lanes, bounded queue (`lane-queue-capacity: 4096`) | N/A |
| Backfill job executor | N/A | `BackfillTaskCoordinator`: dedicated `Executors.newFixedThreadPool(maxConcurrentRequests)`, sized by `marketdata.historical.backfill.max-concurrent-requests: 2`, with a separate `Semaphore` (`maxConcurrentRequests + batchSize`) bounding outstanding job slots for backpressure |
| Kafka producer factories | `tickProducerFactory`/`tickKafkaTemplate` (primary) — tuned for high-volume low-latency (5 in-flight, 64MB buffer) | `durableProducerFactory`/`durableKafkaTemplate` — tuned for durability (1 in-flight, longer timeouts); historical archive events and quality DLQ both use this durable template |
| Provider rate limits | Kite live WS: `max-websocket-connections: 1`, `max-tokens-per-connection: 3000` | Kite historical REST: `historical-max-requests-per-second: 3` (reused Phase 1 fact) — entirely separate limiter/config namespace from the live WS settings |
| Flink job | N/A (Flink reads only the historical-archive topic, §4.4) | Runs as an independent process/cluster (`flink-jobmanager`/`flink-taskmanager` containers), fully separate JVM(s) from the Spring Boot app |
| General-purpose async work | `AsyncConfig.virtualThreadExecutor` (`Executors.newVirtualThreadPerTaskExecutor()`) used for Redis quote-cache writes and `@Async` methods | Shares the same virtual-thread executor where `@Async` is used elsewhere, but backfill's actual chunk-fetch/persist work runs on `BackfillTaskCoordinator`'s own fixed pool, not this one |

### 7.2 NOT isolated (shared)

- **PostgreSQL/HikariCP connection pool:** a **single** pool
  (`maximum-pool-size: 25`, `pool-name: MDS-HikariCP`) serves **both** live-tick
  persistence (`AsyncTimescaleBatchWriter`, referenced in the HikariCP
  connection-timeout comment) **and** historical-backfill writes
  (`JdbcHistoricalBackfillRepository`) **and** Flink's separate JVM process uses
  its *own* independent JDBC connections for the Iceberg `JdbcCatalog` (a
  different Postgres database, `iceberg_catalog`, so that specific load is
  physically separate — but within the main Spring Boot app, live and
  historical DB writes compete for the same 25-connection pool). A burst of
  concurrent historical-backfill writes could reduce the connections available
  to the live-tick batch writer, with no query-priority or separate-pool
  mechanism to protect the live path. `INFERRED` risk (no incident evidence in
  this repository — this is a structural observation from the single-pool config).
- **Redis connection pool:** a single Lettuce pool (`maxTotal=32`) serves the
  only confirmed Redis consumer (`RedisQuoteCacheWriter`, live-quote cache) —
  historical backfill does not appear to use Redis at all based on this audit's
  grep (`VERIFIED_IN_SOURCE` absence of Redis usage in `historical.*` packages),
  so this is a moot/non-issue in practice today, not a real contention risk.
- **Kafka broker/cluster:** single Kafka broker (`docker-compose.yml`:
  `apache/kafka:3.9.0`, `KAFKA_NODE_ID: 1`, replication factor 1 everywhere) —
  live and historical topics share the same single-broker cluster with no
  separate broker pool or quota configuration visible in this repository
  (`VERIFIED_IN_SOURCE` absence of any `client.quota`/broker-level
  per-consumer-group throttling config).

---

## 8. Small-file problem / compaction — explicit statement

**Confirmed, unaddressed risk** (restating and cross-referencing §5.3): the
Iceberg sink commits a new snapshot (and therefore at least one new Parquet
data file per actively-writing partition) on every 60-second Flink checkpoint,
with no compaction job to merge small files afterward. Daily partitioning
(§5.1) reduces, but does not eliminate, this risk — a backfill run spanning
many days will still produce many small per-checkpoint files **within** each
day's partition if the backfill job runs continuously across checkpoint
boundaries. Per the Phase 2 storage-validation doc's own file-count projections
(reused here, not re-derived): Scenario A's full 5-year dataset is estimated at
only **8–9 Parquet files** at Iceberg's 128–256MB target size *if compacted to
that target* — but **without any compaction job**, the actual number of
physical files produced by a 60-second-checkpoint-cadence job run across a
multi-day/multi-chunk backfill will be **far higher** than that 8–9 figure
(a precise count cannot be stated without observing an actual backfill run —
correctly labeled `RECOMMENDED`/`INFERRED`, not fabricated as a measured number).
**Recommendation (`RECOMMENDED`, not implemented today):** add a scheduled
Iceberg maintenance job (e.g. periodic `RewriteDataFiles`/`rewriteDataFiles()`
Iceberg action, run either as a separate Flink batch job or an external cron
invoking Iceberg's Java maintenance API) targeting partitions older than some
age threshold (e.g. >1 day, once no more late-arriving backfill writes are
expected for that partition).

---

## 9. Non-fabricated performance observations (config-derived facts only)

Every figure below is read directly from a configuration file or source
constant in this repository — **none is a measured benchmark result**, and this
is stated explicitly for each line rather than only once at the top.

| Observation | Value | Source |
|---|---|---|
| HikariCP max pool size | 25 | `application.yml` → `spring.datasource.hikari.maximum-pool-size` |
| HikariCP min idle | 10 | `application.yml` → `spring.datasource.hikari.minimum-idle` |
| HikariCP connection timeout | 5,000 ms | `application.yml` → `spring.datasource.hikari.connection-timeout` |
| Redis Lettuce pool max total | 32 | `RedisConfig.redisConnectionFactory()` |
| Redis command timeout | 2,000 ms | `RedisConfig` (`Duration.ofMillis(2000)`) |
| Redis quote cache TTL | 18 hours | `RedisQuoteCacheWriter.QUOTE_TTL` |
| Kafka tick-producer `batch.size` | 65,536 bytes | `KafkaProducerConfig.tickProducerFactory()` |
| Kafka tick-producer `linger.ms` | 5 ms | `KafkaProducerConfig.tickProducerFactory()` |
| Kafka tick-producer `buffer.memory` | 67,108,864 bytes (64 MB) | `KafkaProducerConfig.tickProducerFactory()` |
| Kafka tick-producer `max.in.flight.requests.per.connection` | 5 | `KafkaProducerConfig.tickProducerFactory()` |
| Kafka durable-producer `max.in.flight.requests.per.connection` | 1 | `KafkaProducerConfig.durableProducerFactory()` |
| Kafka `acks` (both producers) | `all` | `KafkaProducerConfig` (both factories) |
| Ingestion ordering lanes | 4 | `application.yml` → `marketdata.ingestion.worker-threads` |
| Ingestion lane queue capacity | 4,096 | `application.yml` → `marketdata.ingestion.lane-queue-capacity` |
| Backfill max concurrent requests | 2 | `application.yml` → `marketdata.historical.backfill.max-concurrent-requests` |
| Backfill batch size | 50 candles/request | `application.yml` → `marketdata.historical.backfill.batch-size` |
| Backfill max chunk span | 60 days | `application.yml` → `marketdata.historical.backfill.max-chunk-days` (Phase 1/2 fact, reused) |
| Kite historical REST rate limit (configured default) | 3 requests/sec | `application.yml` → `marketdata.provider.kite.historical-max-requests-per-second` (Phase 1 fact, reused) |
| TimescaleDB `market_ticks` retention | 90 days | `V12__tick_canonical_identity_and_retention.sql` |
| Flink checkpoint interval (default) | 60,000 ms | `docker-compose.yml` → `CHECKPOINT_INTERVAL_MS`, consumed by `DataLakeArchiveJob` |
| Flink max out-of-orderness (default) | 10 minutes | `docker-compose.yml` → `MAX_OUT_OF_ORDERNESS_MINUTES` |
| Flink task slots per task manager | 2 | `docker-compose.yml` → `FLINK_PROPERTIES.taskmanager.numberOfTaskSlots` |
| Flink job parallelism | Not configured (defaults to Flink's built-in default, effectively 1) | Absence of `setParallelism(...)` anywhere in `flink-datalake/src/main` (confirmed by repository-wide search) |
| Kafka broker replication factor (all topics) | 1 | `docker-compose.yml` single-broker config + `KafkaProducerConfig`'s G8-fix comment |
| Publisher circuit breaker failure threshold | 50 consecutive failures | `PublisherCircuitBreaker` constructor default |
| Publisher circuit breaker recovery timeout | 10,000 ms | `PublisherCircuitBreaker` constructor default |

**No throughput number (events/sec, MB/sec, candles/sec) is stated anywhere in
this document as measured**, because no running instance of this system exists
in this audit environment to measure one. Any such number appearing in prior
Phase 1/2 documents is explicitly re-labeled there as `ASSUMPTION`/`INFERENCE`,
never a `TEST-RESULT`, and this document does not promote any of them to a
measured status.

---

*End of Deliverable H.*
