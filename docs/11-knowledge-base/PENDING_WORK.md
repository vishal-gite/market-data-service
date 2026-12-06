# Pending Work

Work that is approved/scoped but not yet complete, distinct from
[`KNOWN_ISSUES.md`](KNOWN_ISSUES.md) (confirmed defects) and
[`KNOWN_LIMITATIONS.md`](KNOWN_LIMITATIONS.md) (deliberate/unverified scope
boundaries).

| Item | Scope | Blocked by |
|---|---|---|
| Populated-data live Flink derivation run | Prove multi-timeframe OHLCV correctness at real volume on a live cluster | Needs archived production-shaped 1m data in a non-production environment |
| Spring-app-initiated Flink submission | Exercise `FlinkRestClient`/`DerivationOrchestrationService` end-to-end against a live cluster (not just the Flink CLI path) | Needs a rebuilt, non-stale app image deployed against the live compose stack |
| Spring-app-initiated Parquet export | Exercise `ParquetExportClient`/`ExportJobExecutionService` end-to-end against live Garage | Same as above; needs a populated research-dataset revision |
| Live Kafka consumer-lag sampling | Confirm `MicrometerConsumerListener` surfaces real `records-lag-max` values | Needs sustained live Kafka consumer traffic during observation |
| Correction reconciliation end-to-end integration test | Prove the Kafka consumer → stale-partition scheduler → Flink reprocessing → Iceberg reconciliation loop against real Kafka+Flink together | Test infrastructure (embedded/Testcontainers Kafka) not yet added |
| `p0-kafka-canonical-key`, `p2-flink-iceberg-parquet` tracker items | Final reconciliation against `docs/archive/S1_IMPLEMENTATION_STATUS.md` | Owner confirmation of current status (see `docs/archive/service-1-phase5/EXECUTION_TRACKER.md` §3) |
| Iceberg instrument-dimension partitioning | Add partition evolution for instrument, not just day | Requires a scheduled maintenance window / explicit approval given it changes query-planning behavior |
| Explicit `NewTopic` beans for all Kafka topics | Replace broker auto-create reliance | Low-risk, unscheduled |

This list should be reconciled whenever `IMPLEMENTATION_STATUS.md` changes.
