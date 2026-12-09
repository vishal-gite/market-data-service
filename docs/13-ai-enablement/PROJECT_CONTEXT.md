# PROJECT_CONTEXT.md

**Read this first.** This is the compact context an AI agent needs before
touching this repository.

## Business purpose
Service 1 (Market Broker Data Cluster, MBDC; formerly Market Data Service) ingests, normalizes, validates, aggregates,
corrects, persists, and distributes Indian-equity/derivatives market data for
a 3-service platform (S1 this repo, S2 analytics, S3 feature engineering).
See [`../01-overview/SERVICE_PURPOSE.md`](../01-overview/SERVICE_PURPOSE.md).

## Service architecture
- **Live path**: broker WebSocket → decode → normalize → canonical-identity
  resolve → quality-validate/dedup → aggregate candles → persist
  (TimescaleDB/Redis) → publish (Kafka).
- **Historical path**: broker REST backfill → chunking/checkpointing →
  normalize/validate → persist → Kafka archive event → Flink streaming
  archival → Iceberg/Parquet in Garage.
- **Data-lake path**: bounded Flink derivation (additional timeframes),
  correction reconciliation, Iceberg maintenance, research dataset assembly,
  bounded query API, async Parquet export, lineage.

See [`../02-architecture/`](../02-architecture/) for diagrams.

## Technology stack
Java 21, Spring Boot 3, Maven, Kafka, PostgreSQL/TimescaleDB, Redis, Apache
Flink, Apache Iceberg, Garage (S3-compatible object storage). A standalone
Rust decoder library exists but is **not integrated** into the running system
(ADR-009).

## Major subsystems
Connectivity (broker clients), normalization, instrument identity, quality,
candle aggregation + correction, persistence, publishing (Kafka), historical
(backfill/dataset/derivation/export/lineage/query), `flink-datalake` module
(Iceberg/Garage). See [`../07-implementation/PACKAGE_REFERENCE.md`](../07-implementation/PACKAGE_REFERENCE.md).

## Current capabilities / limitations
See [`../01-overview/IMPLEMENTATION_STATUS.md`](../01-overview/IMPLEMENTATION_STATUS.md)
and [`../11-knowledge-base/KNOWN_LIMITATIONS.md`](../11-knowledge-base/KNOWN_LIMITATIONS.md).
Do not assume anything is production-proven beyond what that document states.

## Integration boundaries
S1 never implements pricing/Greeks/features/forecasting (ADR-008). S2/S3
consume via Kafka topics and the historical query/export/lineage REST APIs —
see [`../06-api-contracts/S2_S3_DOWNSTREAM_INTEGRATION.md`](../06-api-contracts/S2_S3_DOWNSTREAM_INTEGRATION.md).

## Important architectural decisions
See [`../12-decisions/README.md`](../12-decisions/README.md) (ADR index).

## Current implementation status
See [`../01-overview/IMPLEMENTATION_STATUS.md`](../01-overview/IMPLEMENTATION_STATUS.md).
Do not restate old "Phase N" terminology from `docs/archive/` as if it
describes current status — that status lives here now.
