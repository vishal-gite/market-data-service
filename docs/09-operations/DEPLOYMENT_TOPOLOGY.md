# Deployment Topology

## Services (`docker-compose.yml`)

| Service | Image | Purpose | Port (host, loopback-bound) |
|---|---|---|---|
| `app` | `market-data-service:latest` (built from local `Dockerfile`) | Service 1 Spring Boot application | `${APP_PORT:-8080}` |
| `postgres` | `timescale/timescaledb-ha:pg16` | TimescaleDB — operational schema + Iceberg JDBC catalog | `${POSTGRES_PORT:-5432}` |
| `redis` | `redis:7-alpine` | Caching / operational state | `${REDIS_PORT:-6379}` |
| `kafka` | `apache/kafka:3.9.0` (KRaft mode, single node) | Event bus | `${KAFKA_PORT:-9092}` external, `kafka:29092` internal |
| `garage` | `dxflrs/garage:v1.0.1` | S3-compatible object storage for the Iceberg/Parquet data lake (MinIO replacement — MinIO's community image was withdrawn from public registries in 2025) | `${GARAGE_S3_PORT:-3900}`, `${GARAGE_ADMIN_PORT:-3903}` |
| `flink-checkpoint-dir-init` | `flink:1.20.5-scala_2.12-java17` | One-shot: fixes checkpoint-volume ownership for the unprivileged `flink` user | n/a (runs once, exits) |
| `flink-jobmanager` | `flink:1.20.5-scala_2.12-java17` | Flink JobManager | `${FLINK_UI_PORT:-8081}` |
| `flink-taskmanager` | `flink:1.20.5-scala_2.12-java17` | Flink TaskManager (2 slots) | n/a |
| `flink-datalake-job-submit` | `flink:1.20.5-scala_2.12-java17` | One-shot: submits `DataLakeArchiveJob` to the JobManager, then exits | n/a |

All host port bindings are loopback-only (`127.0.0.1:...`) by default.

## Required environment variables (`.env`)

Fail-fast required (compose uses `${VAR:?message}` — `docker compose up` will
refuse to start without these set): `MARKET_DATA_DB_PASSWORD`,
`POSTGRES_ADMIN_PASSWORD`, `REDIS_PASSWORD`, `KITE_API_KEY`,
`SERVICE1_API_TOKEN` (shared
with the downstream service(s) consuming the REST API — see
[`CONFIGURATION_REFERENCE.md`](CONFIGURATION_REFERENCE.md)),
`DATALAKE_S3_ACCESS_KEY_ID`, `DATALAKE_S3_SECRET_ACCESS_KEY`.

Optional with defaults: `APP_PORT`, `LOG_LEVEL`, `APP_ENVIRONMENT`,
`POSTGRES_PORT`, `REDIS_PORT`, `KAFKA_PORT`,
`GARAGE_S3_PORT`, `GARAGE_ADMIN_PORT`, `FLINK_UI_PORT`, `DATALAKE_S3_BUCKET`.

Kite deployments supply the BSS origin, consumer bearer and exact identity binding. BSS runs independently with its own PostgreSQL schema and owner credentials. [S1 configuration](CONFIGURATION_REFERENCE.md#broker-session-client) · [BSS deployment](https://github.com/vishal-gite/broker-session-service/blob/main/docs/OPERATIONS.md)

## Data lake path details

- Iceberg catalog: JDBC catalog backed by a dedicated `iceberg_catalog`
  Postgres database (not the operational `market_data_db`).
- Object storage: Garage, S3-API-compatible, at `http://garage:3900`
  internally.
- `DataLakeArchiveJob` consumes `marketdata.historical.archive` (with a
  `marketdata.historical.archive.dlq` dead-letter topic), checkpoints every
  60s, tolerates up to 10 minutes of out-of-orderness.
- AWS SDK checksum settings (`AWS_REQUEST_CHECKSUM_CALCULATION` /
  `AWS_RESPONSE_CHECKSUM_VALIDATION` = `when_required`) are **required** on
  every component touching S3 (jobmanager, taskmanager, job-submit) because
  Garage v1.0.1 rejects the AWS SDK v2.25+ default trailing-checksum
  streaming upload mode — omitting this on any one of them will cause S3
  writes from that component to fail with "Invalid content sha256 hash".

## Build/submit dependency

`flink-datalake-job-submit` mounts
`flink-datalake/target/flink-datalake-job.jar` — this must be built
(`mvn -f flink-datalake/pom.xml package`) **before** `docker compose up`, or
the submit container will fail to find the jar.

## Startup ordering

`app` depends on healthy `postgres`, `redis`, `kafka`. The Flink chain
depends on `flink-checkpoint-dir-init` completing successfully, plus healthy
`kafka`/`postgres` and started `garage`. `flink-datalake-job-submit` depends
on both Flink containers being started and `kafka`/`postgres` healthy and
`garage` started.
