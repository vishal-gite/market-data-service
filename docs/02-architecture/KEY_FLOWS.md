# Key Flows

## Broker integration / live-tick flow

```mermaid
sequenceDiagram
    participant Broker as Broker WebSocket
    participant Conn as Connectivity Client
    participant Dec as Packet Decoder
    participant Norm as Normalizer
    participant Ident as Identity Resolver
    participant Qual as Quality/Dedup
    participant Cdl as Candle Aggregator
    participant Pub as Outbox + Kafka Publisher
    participant DB as TimescaleDB

    Broker->>Conn: binary tick packet
    Conn->>Dec: decode(packet)
    Dec->>Norm: raw fields
    Norm->>Ident: resolve canonical instrument (point-in-time)
    Ident->>Qual: validate + dedup
    Qual->>Cdl: accepted tick
    Cdl->>DB: persist tick / candle update
    Cdl->>Pub: enqueue normalized event (outbox, same transaction as persist)
    Pub->>Pub: async publish to Kafka
```

## Historical ingestion flow

```mermaid
sequenceDiagram
    participant Sched as Backfill Orchestration
    participant Broker as Broker REST API
    participant Norm as Normalize/Validate
    participant DB as TimescaleDB
    participant Outbox as Outbox
    participant Kafka as Kafka (archive topic)
    participant Flink as Streaming Archive Job
    participant Iceberg as Iceberg/Garage

    Sched->>Broker: chunked historical request
    Broker-->>Sched: OHLCV/tick data
    Sched->>Norm: normalize/validate
    Norm->>DB: persist + checkpoint progress
    Norm->>Outbox: enqueue archive event
    Outbox->>Kafka: publish archive event
    Kafka->>Flink: consume
    Flink->>Iceberg: write Parquet / commit snapshot
```

## Correction / reconciliation flow

```mermaid
sequenceDiagram
    participant Eng as Candle Correction Engine
    participant Outbox as Correction Outbox
    participant Kafka as Kafka (correction topic)
    participant Cons as Reconciliation Consumer
    participant Sched as Stale-Partition Scheduler
    participant Derive as Bounded Derivation Job
    participant Iceberg as Iceberg

    Eng->>Outbox: persist correction (same transaction)
    Outbox->>Kafka: publish correction event (retry on failure)
    Kafka->>Cons: consume (dedup by durable event identity)
    Cons->>Sched: mark affected partition stale (generation-tagged)
    Sched->>Derive: trigger reprocessing for stale partitions
    Derive->>Iceberg: RowDelta replace (authoritative candle selection)
```

## Research dataset generation / query / export flow

```mermaid
sequenceDiagram
    participant API as Dataset API
    participant Dataset as Research Dataset Service
    participant Iceberg as Iceberg (pinned snapshot)
    participant Pub as Publication Outbox
    participant Kafka as Kafka (research-dataset-revision topic)
    participant Query as Bounded Query API
    participant Export as Export Service
    participant Garage as Garage (Parquet)

    API->>Dataset: request dataset revision (instruments, range, timeframes)
    Dataset->>Iceberg: resolve/pin snapshot, reconcile coverage
    Dataset->>Pub: persist immutable revision (content hash)
    Pub->>Kafka: publish revision event

    Query->>Iceberg: query pinned snapshot (revision-specific)
    Iceberg-->>Query: OHLCV/OI rows (partition-pruned)

    Export->>Iceberg: bounded read for export job
    Export->>Garage: write Parquet, generate presigned URL
```

## Docker topology

See [`../09-operations/DEPLOYMENT_TOPOLOGY.md`](../09-operations/DEPLOYMENT_TOPOLOGY.md)
for the full service/port/dependency diagram in table form (reflects the
actual `docker-compose.yml` services).
