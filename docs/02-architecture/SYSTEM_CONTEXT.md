# System Context

```mermaid
graph TB
    subgraph External
        KITE[Kite Connect API]
        DHAN[Dhan API]
        ANGEL[Angel One API]
    end

    subgraph "Service 1 — Market Broker Data Cluster (MBDC)"
        S1[Market Broker Data Cluster (MBDC)<br/>Java 21 / Spring Boot]
    end

    subgraph "Service 2 — Market Analytics Service"
        S2[Analytics Service<br/>Java 21 / Spring Boot]
    end

    subgraph "Service 3 — Feature Engineering Service"
        S3[Feature Engineering Service<br/>Python 3.12]
    end

    subgraph Infrastructure
        KAFKA[(Kafka)]
        TSDB[(TimescaleDB)]
        REDIS[(Redis)]
        GARAGE[(Garage / S3)]
        FLINK[Flink Cluster]
    end

    KITE -->|WebSocket + REST| S1
    DHAN -->|WebSocket + REST| S1
    ANGEL -->|WebSocket| S1

    S1 --> TSDB
    S1 --> REDIS
    S1 -->|publish normalized data,<br/>candles, corrections,<br/>dataset/export events| KAFKA
    S1 -->|archive events| KAFKA
    KAFKA --> FLINK
    FLINK --> GARAGE
    FLINK -->|Iceberg catalog| TSDB

    KAFKA -->|consume normalized<br/>market data| S2
    S2 -->|publish analytics events| KAFKA
    KAFKA -->|consume market +<br/>analytics events| S3

    S1 -.->|REST: historical query,<br/>export, lineage| S2
    S1 -.->|REST: historical query,<br/>export, lineage| S3
```

## Boundary summary
- **S1** owns ingestion, normalization, quality, candles, corrections,
  historical archival/derivation/dataset/export/lineage.
- **S2** owns pricing, IV, Greeks, options/futures/volatility/liquidity
  analytics — consumes S1's Kafka output and REST APIs, never implemented
  inside S1.
- **S3** owns feature engineering, datasets (ML sense), labels, serving —
  consumes S1 and S2 Kafka output and REST APIs.

See [`../12-decisions/ADR-008-service-boundaries.md`](../12-decisions/ADR-008-service-boundaries.md)
for the boundary decision record, and
[`../01-overview/SCOPE_AND_BOUNDARIES.md`](../01-overview/SCOPE_AND_BOUNDARIES.md)
for the detailed scope statement.
