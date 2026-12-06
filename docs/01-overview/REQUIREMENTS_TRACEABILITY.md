# Requirements Traceability Matrix

Maps each functional requirement to its implementing components, source
locations, tests, and verification status. "Source" paths are relative to the
repository root. This matrix favors the most architecturally significant
classes per requirement, not an exhaustive file list — see
[`../07-implementation/CLASS_CATALOG.md`](../07-implementation/CLASS_CATALOG.md)
for the full class inventory.

| Req | Components | Representative source | Tests | Status | Limitations |
|---|---|---|---|---|---|
| FR-01 | Kite/Dhan/AngelOne WebSocket clients, decoders | `src/main/java/com/marketdata/connectivity/**` | Provider-specific unit + integration tests | RUNTIME VERIFIED (Kite) / CODE-LEVEL (Dhan, Angel One) | See [`../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md`](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md) |
| FR-02 | Canonical instrument resolver, provider mapping repository | `src/main/java/com/marketdata/instrument/**` | Resolver unit tests + Postgres-backed tests | RUNTIME VERIFIED | Point-in-time mapping edge cases — see known issues |
| FR-03 | Dedup/quality validators | `src/main/java/com/marketdata/quality/**` | Unit tests | RUNTIME VERIFIED | |
| FR-05/06 | `CandleAggregator`, `SessionAwareTimeframeDerivationEngine` | `src/main/java/com/marketdata/candle/**`, `flink-datalake/src/main/java/com/marketdata/datalake/derive/**` | `DerivationTaskProcessorTest`, aggregation unit tests | RUNTIME VERIFIED | 3m/10m/30m/1h/1d populated-data live run not yet performed |
| FR-07 | `CandleCorrectionEngine`, `IcebergRowDeltaWriter` | `src/main/java/com/marketdata/candle/correction/**`, `flink-datalake/src/main/java/com/marketdata/datalake/iceberg/**` | rem-4.3/4.4/4.5 test suites | RUNTIME VERIFIED | Part 1 residual remediation item 8 re-verified the shared `correction_sequence`/`archive_sequence` ordinal is propagated consistently DB upsert → archive event → Iceberg selection; no gap found |
| FR-08 | Kafka publishers (ticks/candles/corrections) | `src/main/java/com/marketdata/publishing/**` | Publisher unit tests | RUNTIME VERIFIED | At-least-once, not exactly-once |
| FR-09 | JDBC repositories, Redis cache | `src/main/java/com/marketdata/persistence/**` | `*PostgresTest` suite | RUNTIME VERIFIED | |
| FR-10 | Historical backfill engine, chunking, checkpoints | `src/main/java/com/marketdata/historical/**` | Backfill unit/integration tests | RUNTIME VERIFIED | |
| FR-11 | `DataLakeArchiveJob` (streaming), `DerivationOrchestrationService`, `DerivationJobStatusPoller`, `DerivationJobRecoveryScheduler` | `flink-datalake/src/main/java/com/marketdata/datalake/job/**`, `src/main/java/com/marketdata/historical/derivation/**` | Flink-datalake module tests; `DerivationJobStatusPollerTest`, `DerivationOrchestrationServiceTest`, `DerivationJobRecoverySchedulerTest`, `FlinkRestClientTest` | RUNTIME VERIFIED (streaming job, prior session) / CODE-LEVEL VERIFIED (bounded-derivation orchestration, output commit correlation — item 4, and interrupted-submission reconciliation — item 6) | Job-specific output commit evidence (`V36`) and submission-attempt reconciliation (`V37`) not yet exercised against a live Flink session cluster |
| FR-12 | Correction reconciliation consumer, stale-partition scheduler, `DatasetManifestEventFactory`, `IcebergSnapshotInspectorClient` | `src/main/java/com/marketdata/historical/derivation/**`, `src/main/java/com/marketdata/historical/manifest/**` | `CandleCorrectionReconciliationConsumerTest`, `StalePartitionReprocessingSchedulerTest`, `DatasetManifestEventFactoryTest`, `DatasetManifestPublicationRecoverySchedulerTest` | CODE-LEVEL VERIFIED | Not proven against live Kafka+Flink together; Part 1 residual remediation items 2/3 (dataset readiness, KI-41 Iceberg commit verification via `SnapshotInspector verify-job`) implemented and unit-tested, not yet runtime-exercised against a populated Iceberg table |
| FR-13/14 | `ResearchDatasetService`, `ResearchDatasetRevisionPublicationService` | `src/main/java/com/marketdata/historical/dataset/**` | 54 tests (Batch 5.4) | CODE-LEVEL VERIFIED | Topic auto-create not re-confirmed live |
| FR-15 | `HistoricalDatasetQueryService`, `IcebergHistoricalQueryReader` | `src/main/java/com/marketdata/historical/query`, `flink-datalake/.../job` | 11+6 tests (Batch 5.5) | CODE-LEVEL VERIFIED | No controller-level MockMvc test |
| FR-16 | `ExportJobExecutionService`, `ParquetExportWriter` | `src/main/java/com/marketdata/historical/export`, `flink-datalake/.../job` | 30+6 tests (Batch 5.6) | CODE-LEVEL VERIFIED (Garage presign RUNTIME VERIFIED) | Java `S3Presigner` path not exercised live |
| FR-17 | `DatasetLineageService`, `HistoricalProcessingMetrics` | `src/main/java/com/marketdata/historical/lineage`, `**/observability` | 17 tests (Batch 5.7) | CODE-LEVEL VERIFIED | No live consumer-lag sample yet |
| FR-18 | REST controllers | `src/main/java/com/marketdata/**/controller` | Controller tests | RUNTIME VERIFIED (via full regression) | See [`../06-api-contracts/REST_API_REFERENCE.md`](../06-api-contracts/REST_API_REFERENCE.md) |

## Maintaining this matrix

Update this table whenever a requirement's implementing components or
verification status changes materially. Do not let it silently drift out of
sync with [`IMPLEMENTATION_STATUS.md`](IMPLEMENTATION_STATUS.md) — both must
agree on status per capability.
