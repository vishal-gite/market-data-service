# Scalability Considerations

## Horizontal scalability points
- **Kafka partitions**: `KAFKA_NUM_PARTITIONS: 3` is the current dev default
  (`docker-compose.yml`); consumer parallelism for any topic is bounded by
  its partition count. Increasing partitions for a topic that already has
  committed offsets must be done carefully (partition count can only
  increase, never decrease, and changes partition-key routing for future
  records).
- **Flink parallelism**: `flink-taskmanager` is configured with
  `taskmanager.numberOfTaskSlots: 2` in the dev compose file — this is a
  development-scale setting, not a production capacity plan. Bounded
  derivation jobs expose configurable resource limits/parallelism per the
  Phase 5.2 requirements; confirm actual current defaults in the job
  submission code before citing a specific number.
- **TimescaleDB**: hypertable chunking enables horizontal partitioning of
  time-series data within a single Postgres instance; true multi-node
  scaling would require TimescaleDB's distributed/multi-node features,
  which are not configured in the current `timescaledb-ha:pg16` single-node
  setup.
- **Application instances**: the Spring Boot `app` service is a single
  instance in `docker-compose.yml`; horizontal scaling would require
  externalizing any in-process state (e.g., confirm the dedup cache and
  in-memory candle aggregation state before assuming multi-instance
  safety — these are currently single-instance-scoped, per
  [`../04-data-processing/DATA_QUALITY_AND_DEDUP.md`](../04-data-processing/DATA_QUALITY_AND_DEDUP.md)
  and [`../04-data-processing/CANDLE_AGGREGATION.md`](../04-data-processing/CANDLE_AGGREGATION.md)).

## Isolation between live and historical workloads
The Flink/Iceberg data-lake path (`flink-datalake` module, separate Maven
module and separate container processes) is architecturally decoupled from
the live JVM ingestion path — they share only Kafka as an integration point
(the live app publishes archive events; Flink consumes them independently).
This isolation means historical/bounded processing load does not directly
compete with live ingestion for the same JVM heap/CPU.

## Known scale-relevant gaps
- Single-broker Kafka replication (KI-04) is a scalability/availability
  limit for any deployment beyond local development.
- No load-test evidence exists for sustained high-throughput ingestion — see
  [`PERFORMANCE_CHARACTERISTICS.md`](PERFORMANCE_CHARACTERISTICS.md).
- The stuck-RUNNING reclaim gap for derivation jobs (KI-31) could allow a
  backlog to accumulate silently under sustained load without an automatic
  recovery mechanism.

## Before scaling the system further
Establish a measured baseline first (see
[`PERFORMANCE_CHARACTERISTICS.md`](PERFORMANCE_CHARACTERISTICS.md)) — do not
add infrastructure capacity to solve a bottleneck that has not been
identified via measurement.
