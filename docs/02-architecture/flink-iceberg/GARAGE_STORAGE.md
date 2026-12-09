# Garage (S3-Compatible Object Storage) Usage

Source: `docker-compose.yml` (garage, flink-jobmanager/taskmanager, flink-datalake-job-submit
services), `infra/garage/garage.toml.example`,
`flink-datalake/src/main/java/com/marketdata/datalake/iceberg/{IcebergBootstrapConfig,
IcebergCatalogBootstrap}.java`, `flink-datalake/src/main/java/com/marketdata/datalake/job/ParquetExportWriter.java`,
`src/main/java/com/marketdata/historical/export/ParquetExportClient.java`,
`docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md`.

## 1. Why Garage, not MinIO

`docker-compose.yml`'s comment block above the `garage` service explains the choice:
MinIO's community container image was withdrawn from public registries in 2025 (the
`minio/minio` project archived its public distribution behind a commercial "AIStor"
license, and `quay.io/minio/minio` now returns `401` without a paid subscription).
**Garage** (`dxflrs/garage:v1.0.1`, https://garagehq.deuxfleurs.fr) is used instead: it is
Apache-2.0 licensed, actively maintained, and implements the S3 API surface
(`PutObject`/`GetObject`/`ListObjects`/multipart) that the Iceberg/Parquet writers
require.

## 2. Deployment topology

```mermaid
flowchart LR
    subgraph compose["docker-compose.yml"]
        GAR["garage\ndxflrs/garage:v1.0.1\nS3 API :3900, Admin API :3903"]
        JM[flink-jobmanager]
        TM[flink-taskmanager]
        SUBMIT[flink-datalake-job-submit\none-shot]
    end
    GAR -->|volumes| META[(garage-meta-data)]
    GAR -->|volumes| DATA[(garage-object-data)]
    JM -->|S3FileIO, http://garage:3900| GAR
    TM -->|S3FileIO, http://garage:3900| GAR
    SUBMIT -->|DATALAKE_S3_ENDPOINT| GAR
```

| Setting | Value | Source |
|---|---|---|
| Image | `dxflrs/garage:v1.0.1` | `docker-compose.yml` |
| S3 API port | `127.0.0.1:${GARAGE_S3_PORT:-3900}:3900` | host-bound to loopback only |
| Admin API port | `127.0.0.1:${GARAGE_ADMIN_PORT:-3903}:3903` | host-bound to loopback only |
| Config file | `./infra/garage/garage.toml` (copied from `garage.toml.example`, real secrets not committed, see `.gitignore`) | mounted read-only |
| Metadata volume | `garage-meta-data:/var/lib/garage/meta` | named volume |
| Object data volume | `garage-object-data:/var/lib/garage/data` | named volume |
| `db_engine` | `sqlite` | `garage.toml.example` |
| `replication_factor` | `1` | single-node local deployment — no replication |
| `s3_region` | `garage-local` | used by the AWS SDK's region provider chain for endpoint construction, not for routing (`DATALAKE_S3_ENDPOINT`/explicit `endpointOverride` always overrides) |
| Healthcheck | `garage status` CLI inside the container | `interval: 5s, timeout: 5s, retries: 20` |

## 3. Bucket structure

The bucket name is configured once, via `DATALAKE_S3_BUCKET` (default `market-data-lake`,
`docker-compose.yml`), and referenced consistently across every component that writes to
or reads from Garage:

- **Iceberg warehouse root**: `ICEBERG_WAREHOUSE: "s3://${DATALAKE_S3_BUCKET:-market-data-lake}/warehouse"`
  — the Iceberg `JdbcCatalog`'s `warehouse` property. Table data/metadata under this root
  follow Iceberg's own internal layout convention (e.g. the verified real object path
  `s3://market-data-lake/warehouse/historical/candles/metadata/00001-....json`, confirmed
  live this session — see §5).
- **Parquet export objects**: written under the same bucket
  (`marketdata.historical.export.s3-bucket` Spring property, default `market-data-lake`),
  at an explicit `objectKey` supplied by the caller of `ParquetExportClient.export(...)`
  (no fixed naming convention is enforced inside `ParquetExportWriter` itself — the key
  is passed through verbatim from the Spring-side `ExportJobExecutionService`).

## 4. `S3FileIO` configuration

Set up once in `IcebergCatalogBootstrap.catalogProperties(IcebergBootstrapConfig)`,
applied to both the Iceberg `JdbcCatalog` (bootstrap connection) and the serializable
`CatalogLoader` used inside the Flink job graph:

| Property | Source env var | Notes |
|---|---|---|
| `io-impl` | — | hardcoded to `org.apache.iceberg.aws.s3.S3FileIO`, only set **if** `DATALAKE_S3_ENDPOINT` is non-null |
| `s3.endpoint` | `DATALAKE_S3_ENDPOINT` | `http://garage:3900` inside the compose network |
| `s3.access-key-id` | `DATALAKE_S3_ACCESS_KEY_ID` | required (`:?Set ... in .env`), no default |
| `s3.secret-access-key` | `DATALAKE_S3_SECRET_ACCESS_KEY` | required, no default |
| `s3.path-style-access` | — | hardcoded `"true"` — Garage, like most self-hosted S3-compatible stores, requires path-style (`http://host/bucket/key`) rather than virtual-hosted-style (`http://bucket.host/key`) addressing |

Both `flink-jobmanager` and `flink-taskmanager` containers (not just the job-submission
client) carry `AWS_REGION: garage-local`,
`AWS_REQUEST_CHECKSUM_CALCULATION: when_required`, and
`AWS_RESPONSE_CHECKSUM_VALIDATION: when_required` — a documented fix (inline comment in
`docker-compose.yml`) for AWS SDK v2 (2.25+) defaulting to trailing-checksum streaming
uploads (`STREAMING-UNSIGNED-PAYLOAD-TRAILER`), which **Garage v1.0.1 rejects** with
`"Invalid content sha256 hash"`. These settings must be present on the JobManager and
TaskManager containers specifically because the Iceberg sink's `S3FileIO`/`JdbcCatalog`
commit path executes inside the job graph (operators + operator coordinators), not only
on the client that submits the job.

`ParquetExportWriter` (the one-shot export subprocess) builds its own `S3Client` and
`S3Presigner` directly via the AWS SDK v2, independently of the Iceberg catalog's
`S3FileIO` wiring, but with the same `endpointOverride`, `region`, static credentials, and
`pathStyleAccessEnabled(true)` configuration pattern.

## 5. Presigned URL generation — real boto3-verified behavior this session

`ParquetExportWriter.presign(...)` builds a `GetObjectPresignRequest` with
`signatureDuration = Duration.ofMinutes(exportSpec.presignExpiryMinutes())`
(`EXPORT_PRESIGN_EXPIRY_MINUTES`, default 60) via `software.amazon.awssdk.services.s3.presigner.S3Presigner`,
and prints the resulting presigned URL as `EXPORT_PRESIGNED_URL=<url>` on stdout for
`ParquetExportClient` to parse.

**Verified via real runtime evidence this session** (not just read from source —
independently exercised against a live Garage container, per
`docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md`):

> Garage presigned-URL support: independently confirmed via `boto3` (`s3v4` signing,
> path-style addressing): `PutObject` succeeded, a presigned `GET` URL was generated and
> successfully downloaded via `curl`; an **unsigned** request for the same object was
> correctly rejected with `403 AccessDenied`. Test object deleted afterward.

This confirms Garage v1.0.1's SigV4 presigned-URL support is functionally correct for
this deployment's path-style/region configuration — the same signing mechanism
`ParquetExportWriter`'s `S3Presigner` relies on, though the boto3 test exercised the proxy
path (direct S3 API calls), **not** `ParquetExportWriter`'s own Java code path end-to-end
(see §6).

## 6. Export upload flow

```mermaid
sequenceDiagram
    participant Spring as ExportJobExecutionService (Spring)
    participant PEC as ParquetExportClient
    participant Sub as ParquetExportWriter (subprocess)
    participant Ice as Iceberg (historical.candles)
    participant S3 as Garage S3 API

    Spring->>PEC: export(instrument, timeframe, from, to, snapshotId, maxRows, objectKey)
    PEC->>Sub: ProcessBuilder java -cp flink-datalake-job.jar ParquetExportWriter\n(EXPORT_* env vars)
    Sub->>Ice: IcebergHistoricalQueryReader.query (bounded, snapshot-pinned scan, row-capped at EXPORT_MAX_ROWS)
    alt zero rows
        Sub-->>PEC: EXPORT_KEY=NONE, EXPORT_ROW_COUNT=0, EXPORT_PRESIGNED_URL=NONE
    else rows present
        Sub->>Sub: writeParquet(rows) to local temp file (EXPORT_SCHEMA)
        Sub->>S3: PutObject(bucket, objectKey, localFile)
        Sub->>S3: presign GetObject (S3Presigner, signatureDuration=EXPORT_PRESIGN_EXPIRY_MINUTES)
        Sub->>Sub: delete local temp file (best-effort)
        Sub-->>PEC: EXPORT_KEY, EXPORT_ROW_COUNT, EXPORT_SIZE_BYTES, EXPORT_TRUNCATED,\nEXPORT_SNAPSHOT_ID, EXPORT_PRESIGNED_URL
    end
    PEC-->>Spring: ParquetExportOutcome
```

Key behaviors from `ParquetExportWriter.main()`:

- **Bounded memory**: `IcebergHistoricalQueryReader.query` applies a row cap
  (`EXPORT_MAX_ROWS`) so at most that many rows are ever held in memory or written to the
  output file — the export's explicit bounded-memory control.
- **Genuine empty-result handling**: if the query returns zero rows, the writer does
  **not** upload or presign anything — Iceberg's Parquet writer never materializes a
  physical file for a zero-row appender (`ParquetFileWriter` is lazily opened on first
  write), so there is genuinely nothing to upload; this is reported explicitly
  (`EXPORT_KEY=NONE`, `EXPORT_PRESIGNED_URL=NONE`) rather than silently producing a
  placeholder.
- **Local temp file lifecycle**: the Parquet file is written to a JVM temp file
  (`Files.createTempFile`, deleted immediately before writing since Parquet's
  `OutputFile` must create the file itself), uploaded via `PutObject`, then deleted
  best-effort in a `finally` block regardless of outcome — the export subprocess holds no
  lingering local copy of exported data after it returns.
- **Export-local schema** (`ParquetExportWriter.EXPORT_SCHEMA`): a flattened,
  consumer-facing schema (`canonical_instrument_id`, `timeframe`,
  `bucket_start_time`/`bucket_end_time` as epoch-millis `long`, OHLCV + `open_interest` +
  `provider`) — deliberately **not** the full internal `HistoricalCandleIcebergSchema`
  (no internal catalog/provenance fields like `source_job_id`/`archive_sequence` are
  exposed in exports).

## 7. Batch 7: main Spring module writer (`GarageRemoteArchivePromoter`)

Until Batch 7, every writer to Garage described above ran inside `flink-datalake`
(Iceberg's `S3FileIO`) or the `ParquetExportWriter` subprocess it launches — the main
Spring module (this repository's primary `src/main` application) never wrote to Garage
directly. Batch 7 added one: `com.marketdata.persistence.archive.GarageRemoteArchivePromoter`
(`src/main/java/com/marketdata/persistence/archive/GarageRemoteArchivePromoter.java`),
which uploads locally-staged, GZIP-compressed JSONL tick/depth archives (produced by the
pre-existing `GzipJsonlLocalArchiver`) to the **same physical Garage instance**, then reads
the object back and recomputes its SHA-256 digest before promoting the owning
`archive_manifests` row (V6) to `VERIFIED` — see `KNOWN_ISSUES.md` KI-57 and
`DATABASE_ARCHITECTURE.md` §2.3 for the retention-gate rationale.

This is a **separate, independent `S3Client`** (`GarageS3ClientConfig`, `@ConditionalOnProperty`
on `marketdata.archive.remote.enabled`, default `false`) from `flink-datalake`'s Iceberg
`S3FileIO`/`ParquetExportWriter` clients — deliberately so, to preserve the documented
classpath-isolation rationale between the two Maven modules (only the lightweight
`software.amazon.awssdk:s3` artifact was added to the main module, not Hadoop/Iceberg).
Configuration (`application.yml`, `marketdata.archive.remote.*`) defaults
`endpoint`/`bucket`/`access-key`/`secret-key` to the existing `DATALAKE_S3_*` env vars, so
by default both writers target the same bucket; `object-key-prefix` (default
`ticks-archive`) keeps this writer's objects namespaced separately from the Iceberg
warehouse and Parquet export paths described in §3.

**Not yet independently runtime-verified against a live Garage container** (unit-tested
with a mocked `S3Client`, and the manifest-state transitions are embedded-Postgres
verified — see `GarageRemoteArchivePromoterTest`, `ArchiveManifestRepositoryPostgresTest`).

## 8. Verified vs. not independently re-verified

**Verified via real runtime evidence this session**: Garage container health/internal
table sync confirmed; a real presigned-URL round-trip (`PutObject` → presigned `GET` →
`curl` download succeeded; unsigned `GET` correctly rejected with `403`) confirmed via
boto3 against the live Garage instance (§5); a real Iceberg table metadata object was
read from Garage by a live `DatasetDerivationJob` run (`ICEBERG_TABLE_DESIGN.md` §6).

**Not independently re-verified in this documentation pass**:

- `ParquetExportWriter`'s own Java code path (as opposed to the boto3 proxy test) has
  **not** been exercised live — `SESSION_EVIDENCE_SUMMARY.md` states this explicitly:
  "The app's own `ParquetExportClient`/`ExportJobExecutionService` Java code path... has
  not been exercised live; this needs a populated research-dataset-revision with real
  archived data, which was not set up this session."
- No populated (non-empty-result) Parquet export with real OHLCV data has been uploaded
  to Garage and downloaded via its presigned URL in this environment.
- The `garage-meta-data`/`garage-object-data` volumes' long-term durability/retention
  behavior (e.g. behavior across a Garage restart or an actual multi-node
  `replication_factor` deployment, which this single-node `replication_factor = 1`
  configuration does not exercise) has not been evaluated — this is a single-node, local
  deployment by design, not a production-HA Garage cluster.
