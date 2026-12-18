# CODEBASE_NAVIGATION.md

Task-oriented navigation map. Paths are relative to the repository root.

| To... | Inspect |
|---|---|
| Trace verified temporal evidence | `CandleCorrectionEvidenceController`, `VerifiedSessionController`, and the [consumer contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md#candle-and-calendar-evidence) |
| Trace observed contract-spec revisions | `src/main/java/com/marketdata/instrument/contractspec/`, [downstream contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md#16-reference-data-interfaces), and `JdbcInstrumentContractSpecHistoryRepositoryPostgresTest` for bounded provider batches and the point-in-time read |
| Change Kite session consumption | `src/main/java/com/marketdata/connectivity/session/`, [S1 extraction inventory](../07-implementation/BROKER_SESSION_EXTRACTION.md) and [BSS owner code](https://github.com/vishal-gite/broker-session-service) |
| Modify Dhan or Angel One live/historical integration | `src/main/java/com/marketdata/connectivity/**` (provider-specific packages/classes); see [`../03-data-providers/`](../03-data-providers/) for current capability status first |
| Investigate missing or incorrect candles | `src/main/java/com/marketdata/candle/**` (live aggregation), `flink-datalake/src/main/java/com/marketdata/datalake/derive/**` (derived timeframes); see [`../04-data-processing/CANDLE_AGGREGATION.md`](../04-data-processing/CANDLE_AGGREGATION.md) |
| Modify canonical instrument identity / mappings | `src/main/java/com/marketdata/instrument/**`; see [`../04-data-processing/NORMALIZATION_AND_IDENTITY.md`](../04-data-processing/NORMALIZATION_AND_IDENTITY.md) |
| Investigate Kafka publication failures | `src/main/java/com/marketdata/publishing/**`; see [`../06-api-contracts/KAFKA_TOPICS_REFERENCE.md`](../06-api-contracts/KAFKA_TOPICS_REFERENCE.md) |
| Investigate correction / reconciliation bugs | `src/main/java/com/marketdata/candle/correction/**`, `src/main/java/com/marketdata/historical/derivation/**`, `flink-datalake/src/main/java/com/marketdata/datalake/iceberg/IcebergRowDeltaWriter.java`; see [`../04-data-processing/CORRECTIONS_AND_RECONCILIATION.md`](../04-data-processing/CORRECTIONS_AND_RECONCILIATION.md) |
| Investigate Flink job failures (streaming or bounded) | `flink-datalake/src/main/java/com/marketdata/datalake/job/**`; Spring-side orchestration: `src/main/java/com/marketdata/historical/derivation/**` (`FlinkRestClient`, `DerivationOrchestrationService`, `DerivationJobStatusPoller`); see [`../02-architecture/flink-iceberg/`](../02-architecture/flink-iceberg/) |
| Modify historical queries | `src/main/java/com/marketdata/historical/query/**`, `flink-datalake/.../job/IcebergHistoricalQueryReader.java` |
| Investigate dataset corrections / stale-partition handling | `src/main/java/com/marketdata/historical/derivation/**` (`CandleCorrectionReconciliationConsumer`, `StalePartitionReprocessingScheduler`) |
| Modify Parquet export | `src/main/java/com/marketdata/historical/export/**`, `flink-datalake/.../job/ParquetExportWriter.java` |
| Modify research dataset assembly/publication | `src/main/java/com/marketdata/historical/dataset/**` |
| Modify lineage or observability | `src/main/java/com/marketdata/historical/lineage/**`, `src/main/java/com/marketdata/historical/observability/**` |
| Modify database schema | `src/main/resources/db/migration/V*.sql` — **additive only**, see [`../05-data-platform/MIGRATION_HISTORY.md`](../05-data-platform/MIGRATION_HISTORY.md) |
| Modify REST API surface | Controller classes under `src/main/java/com/marketdata/**/controller` (or co-located with their package); see [`../06-api-contracts/REST_API_REFERENCE.md`](../06-api-contracts/REST_API_REFERENCE.md) |
| Modify trading calendar / session logic | Trading calendar package under `src/main/java/com/marketdata/calendar/**` |
| Understand the overall class inventory | [`../07-implementation/CLASS_CATALOG.md`](../07-implementation/CLASS_CATALOG.md) |

For full package-level orientation, see
[`../07-implementation/PACKAGE_REFERENCE.md`](../07-implementation/PACKAGE_REFERENCE.md)
and [`../07-implementation/EXECUTION_ENTRY_POINTS.md`](../07-implementation/EXECUTION_ENTRY_POINTS.md).
