# Monitoring & Observability

## Metrics infrastructure
Micrometer, exposed via Spring Boot Actuator (`/actuator/prometheus` or
equivalent registry endpoint, depending on configured registry). No separate
observability platform was introduced — per the mandate, existing Micrometer
infrastructure is reused for all Phase 5 lineage/observability requirements
(Batch 5.7) rather than adding a new one.

## Key metric categories

| Category | What to look for |
|---|---|
| Ingestion throughput/latency | Ticks/sec per provider, decode latency |
| Data quality | Violation counts by `QualityViolationType`, dedup rate |
| Candle aggregation | Candles produced per timeframe, correction counts |
| Kafka publication | Publish success/failure rate, outbox pending-entry count/age |
| Kafka consumer lag | Lag per consumer group (correction-reconciliation consumer is the most operationally important to watch — see Runbooks) |
| Flink job processing | Throughput, latency, checkpoint duration/failures, backpressure |
| Stale-partition backlog | Pending stale-partition count/age (`StalePartitionReprocessingScheduler`) |
| Dataset/export | Query latency, export job duration/failure rate, presigned-URL issuance count |
| Lineage | Processing version/configuration tags on dataset revision metrics |

## Actuator exposure caveat
`/actuator/**` is currently fully `permitAll()` (KI-03) — treat actuator
endpoints as sensitive until this is remediated; do not expose the port
publicly beyond the loopback binding already enforced by
`docker-compose.yml`.

## Logs
`LOG_FILE_DIRECTORY` (mounted to a host path in `docker-compose.yml`),
`LOG_SERVICE=S1` tag for cross-service log aggregation alongside S2/S3,
`LOG_LEVEL` configurable per environment.

## What is NOT yet instrumented (verify before assuming it exists)
Per [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
and [`../01-overview/IMPLEMENTATION_STATUS.md`](../01-overview/IMPLEMENTATION_STATUS.md),
treat any specific dashboard/alerting-threshold claim as unverified unless
explicitly confirmed in those documents — this restructuring did not
discover a dedicated dashboard-as-code or alerting-rules file in the
repository; if one exists, update this document with its location.
