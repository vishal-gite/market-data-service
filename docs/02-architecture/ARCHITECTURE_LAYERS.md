# Architecture Layers

```mermaid
graph TB
    subgraph "Connectivity Layer"
        WS[Broker WebSocket Clients<br/>Kite / Dhan / Angel One]
        REST_C[Broker REST Clients<br/>historical backfill]
        AUTH[Auth / Token Management]
    end

    subgraph "Processing Layer"
        DECODE[Binary Packet Decoders]
        NORM[Normalization]
        IDENT[Instrument Identity Resolution]
        QUAL[Quality Validation + Dedup]
        CANDLE[Candle Aggregation + Correction]
    end

    subgraph "Persistence Layer"
        REPO[Repositories — JDBC/TimescaleDB]
        CACHE[Redis cache]
        SPOOL[Fallback disk spool]
    end

    subgraph "Publishing Layer"
        OUTBOX[Transactional Outbox]
        KPUB[Kafka Producers]
    end

    subgraph "Historical / Data-Lake Layer"
        BACKFILL[Backfill Orchestration]
        DERIVE[Derivation Orchestration]
        DATASET[Research Dataset Assembly]
        EXPORT[Export Service]
        LINEAGE[Lineage Service]
        QUERY[Bounded Iceberg Query API]
    end

    subgraph "flink-datalake module (separate process)"
        ARCHJOB[Streaming Archive Job]
        DERJOB[Bounded Derivation Job]
        ICEBERG[Iceberg RowDelta Writer / Tables]
        MAINT[Compaction / Maintenance Jobs]
    end

    WS --> DECODE --> NORM --> IDENT --> QUAL --> CANDLE
    REST_C --> BACKFILL --> NORM
    AUTH --> WS
    AUTH --> REST_C

    CANDLE --> REPO
    CANDLE --> CACHE
    REPO -. degraded mode .-> SPOOL

    CANDLE --> OUTBOX --> KPUB
    BACKFILL --> OUTBOX

    KPUB -->|archive topic| ARCHJOB
    ARCHJOB --> ICEBERG
    DERIVE --> DERJOB --> ICEBERG
    MAINT --> ICEBERG
    DATASET --> ICEBERG
    EXPORT --> ICEBERG
    QUERY --> ICEBERG
    LINEAGE --> DATASET
    LINEAGE --> DERIVE
```

## Layer responsibilities
- **Connectivity**: broker-specific auth, WebSocket session management,
  binary/REST client implementations. See
  [`../03-data-providers/`](../03-data-providers/).
- **Processing**: the real-time hot path — decode → normalize → resolve
  identity → validate/dedup → aggregate. See
  [`../04-data-processing/`](../04-data-processing/).
- **Persistence**: TimescaleDB repositories, Redis, and disk-spool fallback
  for degraded-infrastructure operation. See
  [`../05-data-platform/`](../05-data-platform/).
- **Publishing**: reliable Kafka publication via the transactional outbox
  pattern (ADR-004). See [`../06-api-contracts/KAFKA_TOPICS_REFERENCE.md`](../06-api-contracts/KAFKA_TOPICS_REFERENCE.md).
- **Historical/data-lake (Spring side)**: orchestrates but does not itself
  execute Flink jobs — submits, polls, and reconciles.
- **flink-datalake module**: a separate Maven module and separate
  containers; executes the actual bounded/streaming Flink jobs against
  Iceberg. See [`flink-iceberg/`](flink-iceberg/).
