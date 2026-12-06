# Configuration Reference

Primary configuration source: `src/main/resources/application.yml` (Spring
Boot), overridden at runtime by the environment variables set in
`docker-compose.yml`. This document summarizes the categories; always check
`application.yml` directly for the authoritative current defaults/property
names, since configuration evolves faster than documentation.

## Datasource / persistence
`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`,
`SPRING_DATASOURCE_PASSWORD` — TimescaleDB connection.
`MARKETDATA_PERSISTENCE_FALLBACK_SPOOL_DIR`,
`MARKETDATA_PERSISTENCE_EMERGENCY_SPOOL_DIR` — local disk spool directories
used when the database is unavailable (see
[`RUNBOOKS.md`](RUNBOOKS.md)).

## Redis
`SPRING_DATA_REDIS_HOST`, `SPRING_DATA_REDIS_PORT`,
`SPRING_DATA_REDIS_PASSWORD`.

## Kafka
`SPRING_KAFKA_BOOTSTRAP_SERVERS`.
`MARKETDATA_PUBLISHING_FALLBACK_SPOOL_DIR` — local spool for publication
fallback when Kafka is unavailable.
`MARKETDATA_ARCHIVE_STAGING_DIR` — staging directory for historical archive
events before Flink consumption.

## Broker credentials
`KITE_API_KEY`, `KITE_API_SECRET`, `KITE_REDIRECT_URL`,
`TOKEN_ENCRYPTION_SECRET` (encrypts stored broker access tokens at rest).
Dhan/Angel One credentials: see
[`../03-data-providers/`](../03-data-providers/) for the specific property
names per provider.

## Security
`MARKETDATA_SECURITY_SERVICE_API_TOKEN` (env: `SERVICE1_API_TOKEN`) — shared
bearer token validated by `ServiceApiTokenFilter` for the protected REST
surface. **If unset, every protected request is rejected (KI-01)** — this is
currently a fail-closed-at-request-time rather than fail-fast-at-startup
behavior; be aware when debugging unexpected 401/403s after a fresh
deployment.

## Data lake (Flink/Iceberg/Garage)
`ICEBERG_JDBC_URI`, `ICEBERG_JDBC_USER`, `ICEBERG_JDBC_PASSWORD`,
`ICEBERG_WAREHOUSE`, `DATALAKE_S3_ENDPOINT`, `DATALAKE_S3_ACCESS_KEY_ID`,
`DATALAKE_S3_SECRET_ACCESS_KEY`, `DATALAKE_S3_BUCKET`, `AWS_REGION` (set to
`garage-local`, must match `infra/garage/garage.toml`'s configured
`s3_region` even though it isn't used for endpoint routing),
`AWS_REQUEST_CHECKSUM_CALCULATION`, `AWS_RESPONSE_CHECKSUM_VALIDATION` (both
must be `when_required` for Garage v1.0.1 compatibility — see
[`DEPLOYMENT_TOPOLOGY.md`](DEPLOYMENT_TOPOLOGY.md)).

## Observability / logging
`LOG_SERVICE` (fixed to `S1`), `LOG_FILE_DIRECTORY`, `LOG_LEVEL`,
`APP_ENVIRONMENT`. Micrometer metrics are exposed via Spring Boot Actuator —
see [`MONITORING.md`](MONITORING.md).

## Precedence
Environment variables set by `docker-compose.yml` override
`application.yml` defaults (standard Spring Boot relaxed-binding behavior).
Never hardcode a secret value in `application.yml` or any committed file —
secrets must only ever be supplied via `.env` (untracked) or a secret
manager in production.
