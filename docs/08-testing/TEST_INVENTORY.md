# Test Inventory — Infrastructure-Backed Tests

This lists every test class in the repository that depends on real external
infrastructure (PostgreSQL via Testcontainers/embedded-postgres, or a
Flink/Kafka integration harness), since these are the tests most load-bearing
for correctness claims. Plain unit tests (144 files) are not enumerated
individually here — see
[`TESTING_STRATEGY.md`](TESTING_STRATEGY.md) for the full-repository count
methodology.

| Test class | Path | Mechanism | Verifies |
|---|---|---|---|
| `CandleCorrectionEnginePostgresTest` | `src/test/java/com/marketdata/candle/correction/` | Testcontainers Postgres 16 | Candle correction persistence against real constraints |
| `CandleCorrectionOutboxPostgresTest` | `src/test/java/com/marketdata/candle/correction/outbox/` | Embedded-postgres + real Flyway (baseline V18+) | Transactional correction outbox persistence/retry (rem-4.1) |
| `JdbcCoverageLedgerRepositoryPostgresTest` | `src/test/java/com/marketdata/historical/coverage/` | Postgres-backed | Historical coverage ledger read/write semantics |
| `DatasetProcessingFoundationPostgresTest` | `src/test/java/com/marketdata/historical/dataset/` | Embedded-postgres + real Flyway (V19-V23) | Research dataset/job/revision/constituent/stale-partition repositories end-to-end |
| `JdbcResearchDatasetRevisionPublicationRepositoryPostgresTest` | `src/test/java/com/marketdata/historical/dataset/` | Postgres-backed | Revision publication outbox persistence |
| `JdbcExportJobRepositoryPostgresTest` | `src/test/java/com/marketdata/historical/export/` | Postgres-backed | **Zero `@Test` methods — see KI-08. Does not currently provide coverage.** |
| `JdbcDatasetManifestPublicationRepositoryPostgresTest` | `src/test/java/com/marketdata/historical/manifest/` | Postgres-backed | Manifest publication outbox persistence |
| `JdbcCanonicalInstrumentRepositoryPostgresTest` | `src/test/java/com/marketdata/instrument/canonical/` | Testcontainers Postgres 16 | Canonical instrument upsert/refresh semantics (R21 regression) |
| `JdbcInstrumentMasterSnapshotRepositoryPostgresTest` | `src/test/java/com/marketdata/instrument/snapshot/` | Testcontainers Postgres 16 | Instrument master snapshot run lifecycle, dedup, point-in-time lookup |
| `JdbcTimescaleTickRepositoryIntegrationTest` | `src/test/java/com/marketdata/persistence/repository/` | Postgres/TimescaleDB-backed | Tick persistence against TimescaleDB-specific behavior |
| `JdbcCheckpointRepositoryPostgresTest` | `src/test/java/com/marketdata/recovery/checkpoint/` | Postgres-backed | Checkpoint persistence/recovery |
| `DataLakeArchiveJobIntegrationTest` | `flink-datalake/src/test/java/com/marketdata/datalake/job/` | Flink MiniCluster + local Iceberg catalog | Streaming archive job end-to-end |
| `DatasetDerivationJobTest` | `flink-datalake/src/test/java/com/marketdata/datalake/job/` | Flink local execution | Bounded derivation job logic (unit-level, not full integration) |
| `IcebergCatalogBootstrapTest` | `flink-datalake/src/test/java/com/marketdata/datalake/iceberg/` | Local/Hadoop Iceberg catalog | Catalog/table bootstrap behavior |

## Gaps (cross-reference `KNOWN_ISSUES.md`)
- No embedded/real-Kafka integration test proves the full
  consume → reprocess → reconcile loop for correction reconciliation (KI-13).
- No test exercises `IcebergCompactionJob` or `ParquetExportWriter` against
  populated data in a live cluster (KI-32, KI-33).
- `JdbcExportJobRepositoryPostgresTest` needs real assertions added (KI-08).
