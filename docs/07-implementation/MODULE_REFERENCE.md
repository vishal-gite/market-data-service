# Module Reference — Market Broker Data Cluster (MBDC)

The repository contains two Maven modules plus a non-Maven Rust sidecar. They are **independently built** and communicate only through Kafka topics and shared Postgres/Iceberg state — never a shared classpath.

## 1. Main application module (root `pom.xml`)

**Artifact root:** `src/main/java/com/marketdata/...`

The Spring Boot 3.3.2 / Java 21 application that is the system-of-record runtime process. It owns:
- Real-time market-data ingestion from broker WebSocket feeds (Kite Connect, Angel One), binary packet decoding, per-instrument-ordered dispatch.
- Tick normalization (price/unit/timestamp/depth canonicalization).
- Data-quality validation, anomaly/spike detection, deduplication, and DLQ quarantine.
- In-memory 1-minute candle aggregation plus multi-timeframe roll-ups, late-tick correction, and an outbox-based correction publication pipeline.
- Kafka publication of normalized ticks, candles, and corrections.
- Persistence of normalized data (JDBC/Timescale-style batch writers) and Redis-backed quote caching.
- Instrument master and provider-instrument-mapping synchronization, canonical instrument identity resolution.
- Subscription lifecycle management (what instruments/strategies are actively subscribed on which provider feed), including a dynamic ATM option strategy.
- Scoped Kite session discovery and bounded credential caching through BSS for live and historical market data.
- Market calendar (trading holidays/sessions) and market-state transition scheduling.
- The full **historical data subsystem**: REST APIs, backfill/chunking against provider historical APIs (rate-limited), archival to Kafka for Flink/Iceberg consumption, coverage-gap detection, dataset/revision/publication lifecycle, Flink job orchestration (via REST client) and derivation-status polling, and export job management.
- Cross-cutting observability (metrics facade, tracing, MDC logging context) and recovery/reconciliation schedulers.
- The Java-side integration point for the Rust sidecar (`rustsidecar` package).

See [`PACKAGE_REFERENCE.md`](./PACKAGE_REFERENCE.md) for the 17 top-level packages and [`CLASS_CATALOG.md`](./CLASS_CATALOG.md) for the significant classes within them.

**Build:** `mvn clean package` (root). **Run:** `mvn spring-boot:run` or the built jar.

## 2. `flink-datalake` module

**Artifact root:** `flink-datalake/src/main/java/com/marketdata/datalake/...` (30 files; packages: `derive`, `job`, `iceberg`, `serde`, `model`, `sink`)

A standalone Flink 1.20.5 / Iceberg 1.12.0 module providing the system's historical data-lake layer. It is **not** a module of the root reactor; it is built and deployed to a Flink cluster independently. Responsibilities:
- **Archival** (`DataLakeArchiveJob`): consumes `marketdata.historical.archive` from Kafka, parses/independently re-validates candle records, routes valid records to an Iceberg table sink and malformed/invalid records to a DLQ side output.
- **Derivation** (`DatasetDerivationJob`): a bounded batch job that derives 3m/5m/10m/15m/30m/1h/1d candles from already-archived, authoritative 1-minute Iceberg rows and publishes them atomically into `historical.candles`, one Iceberg snapshot per `DerivationTaskSpec` (instrument + trading date + target timeframes). Takes its task list via a file path or inline JSON env var; it is itself calendar-unaware — session boundaries are resolved by the Spring-side caller.
- **Compaction** (`IcebergCompactionJob`): a second, independently scheduled job (not embedded in the archive job's always-on streaming graph) that compacts small files accumulated by continuous ingestion, using Iceberg-Flink's native `TableMaintenance` API.
- **Query/export utilities**: `IcebergHistoricalQueryReader` and `ParquetExportWriter` are small, Flink-free subprocess entry points invoked by the main Spring module (via `IcebergHistoricalQueryClient` / `ParquetExportClient`) to read bounded Iceberg query results or export Parquet files without pulling AWS-SDK/Iceberg dependencies into the main module's own classpath.
- **Snapshot reconciliation**: `SnapshotInspector` is a tiny, Flink-free entry point used by the Spring side to discover which Iceberg snapshot a completed `DatasetDerivationJob` run actually committed, for recording in `dataset_processing_jobs.produced_iceberg_snapshot_id`.

**Build:** `mvn -f flink-datalake\pom.xml clean package` (produces a shaded jar). **Deploy:** `flink run -c <job-main-class> flink-datalake\target\flink-datalake-*.jar`.

## 3. Rust sidecar (`rust/`)

A separately toolchained Rust process. Its Java-side integration surface lives in the main module's `rustsidecar` package (8 files), which handles mapping-sync communication (`RustMappingSyncService`) between the JVM and the Rust process. The Rust sidecar's own internals are out of scope for this Java-focused documentation set — only its Java integration point is catalogued in [`CLASS_CATALOG.md`](./CLASS_CATALOG.md).

## 4. Cross-module communication summary

| From | To | Mechanism |
|---|---|---|
| Main app (ingestion→candle) | `flink-datalake` (`DataLakeArchiveJob`) | Kafka topic `marketdata.historical.archive` |
| Main app (`DerivationOrchestrationService`) | `flink-datalake` (`DatasetDerivationJob`) | Flink REST API job submission (task spec as file/JSON env var) + shared Postgres (`dataset_processing_jobs`) + Iceberg catalog |
| `flink-datalake` (`DatasetDerivationJob`) | Main app | Writes to shared Iceberg table `historical.candles`; status polled by `DerivationJobStatusPoller` via Flink REST API |
| Main app (`IcebergHistoricalQueryClient` / `ParquetExportClient`) | `flink-datalake` subprocess entry points | Process invocation (not Flink-managed), stdout line-based protocol |
| Main app (JVM) | Rust sidecar | Kafka + the `rustsidecar` package's `RustMappingSyncService` |
