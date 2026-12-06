# CHANGE_IMPACT_GUIDE.md

What else may be affected when changing each critical subsystem.

| Changing... | May affect | Required checks |
|---|---|---|
| **Normalized candle schema** (fields, types) | Kafka candle events, TimescaleDB columns, Iceberg candle table schema, derivation engine, S2/S3 consumers | Schema-evolution safety for Iceberg (additive/compatible only); Kafka consumer compatibility; migration for TimescaleDB |
| **Canonical identity resolution** | Every downstream persistence/publication/archival path (all read/write provider-aware identity) | Re-run full regression; verify point-in-time resolution still used everywhere (no "as of now" regressions) |
| **Kafka event schemas** | Any consumer (internal reconciliation consumer, S2, S3) | Version the event or confirm backward compatibility; update [`../06-api-contracts/KAFKA_TOPICS_REFERENCE.md`](../06-api-contracts/KAFKA_TOPICS_REFERENCE.md) |
| **Candle aggregation logic (live or derived)** | All timeframes sharing the aggregation engine; downstream dataset derivation; historical query results | Re-verify OHLCV correctness with worked examples; check session-boundary edge cases |
| **Database constraints** (FK/unique/check) | Existing data compatibility, migration ordering, dependent `*PostgresTest` baseline versions | Confirm migration is additive; re-run Postgres-backed tests at the correct baseline version (several tests pin a specific `V<N>` baseline — see [`../05-data-platform/MIGRATION_HISTORY.md`](../05-data-platform/MIGRATION_HISTORY.md)) |
| **Iceberg schema** | RowDelta writer, derivation job, query reader, export writer — all read/write the same schema | Partition-evolution compatibility; re-run `flink-datalake` regression; verify snapshot summary/operation-identity fields unaffected |
| **Correction generation / stale-partition logic** | Reconciliation consumer, reprocessing scheduler, Iceberg authoritative selection | Re-run the A-B-A non-consecutive-duplicate regression test; verify generation-guard logic still prevents stale completion |
| **Dataset versioning** | Content hash, no-op-refresh detection, lineage, all consumers of a specific revision's pinned snapshot | Confirm immutability preserved; re-verify snapshot-pin correctness for historical queries |
| **Export contracts** (API shape, file format) | S2/S3 or external consumers of exported Parquet | Version the export format/API if consumers depend on structure |

## General rule

If a change touches more than one subsystem row above, treat it as a
cross-cutting change: read every affected row's "required checks" before
starting, not just the primary one.
