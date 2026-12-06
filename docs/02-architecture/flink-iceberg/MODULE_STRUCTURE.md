# `flink-datalake` Module Structure

> Scope: this document describes the `flink-datalake` Maven module only. It does not
> modify or re-validate any source; everything below is grounded in the files cited.

## 1. Why it is a separate build

`flink-datalake/pom.xml` (header comment, lines 1–11) is deliberately **not** a module
of the root reactor `pom.xml`. Flink/Iceberg/Hadoop/AWS-SDK pull an old, version-pinned
Guava/Jackson/Netty dependency graph that would risk silent classpath conflicts with the
Spring Boot application if merged into one build. The module is built independently:

```
mvn -f flink-datalake/pom.xml package
```

This mirrors the existing `rust/` sibling-build pattern described in the same header
comment: the Spring Boot app, the Rust sidecar, and this Flink job are **three
independently built artifacts that only communicate at runtime** — over Kafka, over the
Flink JobManager's REST API, or via short-lived subprocess invocation of the job's own
jar — **never via a shared classpath**.

- Group/artifact: `com.marketdata.datalake:flink-datalake-job:1.0.0-SNAPSHOT` (jar)
- Target bytecode: Java 17 class files (`maven.compiler.release=17`), compiled with a
  local JDK 21 toolchain via cross-compilation, because the cluster runs the official
  `flink:1.20.5-scala_2.12-java17` image.
- Key versions: Flink `1.20.5`, Iceberg `1.12.0`, Jackson `2.17.2`, SLF4J `2.0.16`
  (`flink-datalake/pom.xml` `<properties>`).

## 2. Package layout

Source root: `flink-datalake/src/main/java/com/marketdata/datalake/`

| Package | Classes | Responsibility |
|---|---|---|
| `job` | `DataLakeArchiveJob`, `DatasetDerivationJob`, `IcebergCompactionJob`, `IcebergHistoricalQueryReader`, `ParquetExportWriter`, `RecordRouter`, `SnapshotInspector` | Flink job `main()` entrypoints and the stream-processing operators they wire together. |
| `derive` | `DerivationTaskSpec`, `DerivationTaskProcessor`, `SessionAwareTimeframeDerivationEngine`, `TimeFrame`, `DerivedCandle`, `DerivationResult`, `DerivationTaskResult`, `IcebergArchiveRecordConverter` | The bounded-derivation domain logic (see `BOUNDED_DERIVATION_JOB.md`), Flink-free and independently unit-testable. |
| `iceberg` | `HistoricalCandleIcebergSchema`, `IcebergBootstrapConfig`, `IcebergCatalogBootstrap`, `IcebergRowDeltaWriter`, `AuthoritativeCandleAmbiguityException`, `IcebergConcurrentWriteConflictException` | Table schema, catalog bootstrap, and the atomic `RowDelta` replace writer (see `ICEBERG_TABLE_DESIGN.md`). |
| `model` | `ArchiveCandleRecord`, `ArchiveRecordValidator`, `DlqEvent` | Archive-topic record model and independent re-validation. |
| `serde` | `ArchiveJsonMapper`, `ArchiveRecordDeserializationSchema`, `DlqEventSerializationSchema`, `ParsedEnvelope` | Kafka (de)serialization. |
| `sink` | `ArchiveRecordRowConverter`, `ArchiveRowTableSchema` | Converts validated records into Flink `Row`s matching the Iceberg table column order. |

Four `job` classes are independent `main()` entrypoints inside the one shaded jar
(`flink-datalake-job.jar`), selected at submission time by `entryClass`/`-cp` main-class
name, not by separate artifacts:

- `DataLakeArchiveJob` — always-on streaming job (`STREAMING_ARCHIVE_JOB.md`).
- `DatasetDerivationJob` — bounded, Flink-submitted batch job (`BOUNDED_DERIVATION_JOB.md`).
- `IcebergCompactionJob` — periodic maintenance job (`RewriteDataFiles`/`RewriteManifests`/
  `ExpireSnapshots`, see `ICEBERG_TABLE_DESIGN.md`).
- `SnapshotInspector` / `ParquetExportWriter` / `IcebergHistoricalQueryReader` — tiny,
  Flink-free, one-shot CLI utilities run as plain subprocesses (no Flink
  `StreamExecutionEnvironment` involved), invoked by the Spring app for reconciliation and
  export without a classpath dependency.

## 3. How the main Spring app invokes this module

The Spring application never imports `flink-datalake` classes directly (enforced by the
separate-build boundary above). All interaction is either:

1. **HTTP calls to the Flink JobManager REST API** (same session cluster that also runs
   the always-on `DataLakeArchiveJob`), or
2. **Short-lived `java -cp flink-datalake-job.jar <MainClass>` subprocess invocations**
   of the module's own one-shot utility classes.

```mermaid
flowchart LR
    subgraph Spring["Spring Boot app (com.marketdata.historical.*)"]
        DOS[DerivationOrchestrationService]
        FRC[FlinkRestClient]
        POLL[DerivationJobStatusPoller]
        SIC[IcebergSnapshotInspectorClient]
        PEC[ParquetExportClient]
    end
    subgraph Flink["Flink session cluster (flink-jobmanager:8081)"]
        JM[JobManager REST API]
        DDJ[DatasetDerivationJob]
        DLA[DataLakeArchiveJob\nalways-on]
    end
    subgraph Subprocess["One-shot JVM subprocesses (java -cp flink-datalake-job.jar ...)"]
        SI[SnapshotInspector]
        PEW[ParquetExportWriter]
    end

    DOS -->|submitJob tasksJson| FRC
    FRC -->|POST /jars/:id/run| JM
    JM -->|submits job graph| DDJ
    POLL -->|GET /jobs/:id| FRC
    FRC -->|GET /jobs/:id| JM
    POLL -->|on FINISHED| SIC
    SIC -->|spawns process| SI
    PEC -->|spawns process| PEW
```

### 3.1 Job submission (`FlinkRestClient`, `src/main/java/com/marketdata/historical/derivation/FlinkRestClient.java`)

- Uses `java.net.http.HttpClient` directly (the codebase's existing convention for
  outbound HTTP — no `RestTemplate`/`WebClient` bean is configured).
- `submitJob(tasksJson)`: resolves/uploads the jar (`POST /jars/upload`, cached jar id,
  re-upload-once on a `404` indicating the JobManager lost its cached upload), then
  `POST /jars/{jarId}/run` with `entryClass=com.marketdata.datalake.job.DatasetDerivationJob`
  and the task-list JSON as a program argument. Returns the Flink `jobid`.
  Config keys: `marketdata.historical.derivation.flink.rest-base-url` (default
  `http://localhost:8081`), `...flink.jar-path` (default
  `flink-datalake/target/flink-datalake-job.jar`), `...flink.request-timeout-seconds`
  (default 30).
- `pollStatus(flinkJobId)`: `GET /jobs/{id}`, maps the raw Flink `state` string to
  `FlinkJobState` (`src/main/java/com/marketdata/historical/derivation/FlinkJobState.java`).
- `cancel(flinkJobId)`: best-effort `PATCH /jobs/{id}?mode=cancel`; failures are logged,
  never thrown — cancellation is advisory.

### 3.2 Status polling and reconciliation (`DerivationJobStatusPoller`)

`src/main/java/com/marketdata/historical/derivation/DerivationJobStatusPoller.java`,
`@Scheduled(fixedDelayString = "${marketdata.historical.derivation.flink.poll-interval-ms:15000}")`:
sweeps every `dataset_processing_jobs` row of type `TIMEFRAME_DERIVATION` that is
`RUNNING` and has a recorded `flink_job_id`, polls Flink, and reconciles terminal states.
Full detail in `BOUNDED_DERIVATION_JOB.md` §4.

### 3.3 Snapshot reconciliation and export (subprocess invocation)

`IcebergSnapshotInspectorClient` and `ParquetExportClient`
(`src/main/java/com/marketdata/historical/{derivation,export}/*.java`) spawn
`ProcessBuilder("java", "-cp", jarPath, "<MainClass>")` against the same
`flink-datalake-job.jar`, read the process's stdout (plain `KEY=value` lines, not JSON,
to avoid a Jackson-version coupling across the module boundary), and enforce a timeout
(`waitFor(timeoutSeconds, TimeUnit.SECONDS)`, default 60s for the snapshot inspector and
120s for export) with `destroyForcibly()` on timeout. Both no-op gracefully
(`Optional.empty()` / thrown `ParquetExportFailedException`) if the jar file is absent,
matching the existing codebase convention for optional infrastructure.

## 4. Deployment topology (`docker-compose.yml`)

| Service | Image | Role |
|---|---|---|
| `flink-jobmanager` | `flink:1.20.5-scala_2.12-java17` | Session cluster JobManager; REST API on `8081`; 2 task slots total (`flink-taskmanager`). |
| `flink-taskmanager` | same | Executes task graphs for both the always-on archive job and any submitted `DatasetDerivationJob`/`IcebergCompactionJob` runs. |
| `flink-datalake-job-submit` | same | One-shot container: `flink run -d -m flink-jobmanager:8081 /opt/flink/usrlib/flink-datalake-job.jar`, submits `DataLakeArchiveJob` at `docker compose up` time, then exits. |
| `garage` | `dxflrs/garage:v1.0.1` | S3-compatible object storage backing the Iceberg warehouse (see `GARAGE_STORAGE.md`). |

The JobManager and TaskManager containers carry the same `AWS_REGION`,
`AWS_REQUEST_CHECKSUM_CALCULATION=when_required`, `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required`
environment variables as the submit container, because the Iceberg sink's `S3FileIO` /
`JdbcCatalog` commit path executes **inside** the job graph (operators + operator
coordinators), not only on the submitting client.

## 5. Verified vs. not independently re-verified (this documentation pass)

**Verified via real runtime evidence this session** (`docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md`):
a real `DatasetDerivationJob` jar was rebuilt from current source and submitted via
`flink run -d -m flink-jobmanager:8081` against a live two-container Flink cluster;
after a resource-sizing correction (parallelism 4 → 1 for 2 available slots) the job
reached Flink state `FINISHED`; TaskManager logs confirmed real `S3FileIO` loading, a
real Iceberg metadata refresh against an object in Garage, and a real `SnapshotScan`.

**Not independently re-verified in this documentation pass**: the Spring application's
own `FlinkRestClient`/`DerivationOrchestrationService` HTTP-submission code path has not
itself been exercised against a live cluster (only the equivalent `flink run` CLI path
was exercised in the evidence above, which hits the same REST endpoint via a different
HTTP client) — see `SESSION_EVIDENCE_SUMMARY.md` "Known, explicitly-stated remaining
gaps". This documentation pass re-read the current source of all classes described above
but did not re-run the Docker-based verification.
