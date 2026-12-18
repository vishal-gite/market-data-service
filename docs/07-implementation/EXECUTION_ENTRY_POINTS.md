# Execution Entry Points — Market Broker Data Cluster (MBDC)

This document lists every way external stimuli enter the running system: REST endpoints, the one Kafka consumer, scheduled jobs, application lifecycle/event listeners, WebSocket callback handlers, and the Flink job main classes. Use it to answer "what triggers this code path?"

## 1. REST controllers

| Base path | Controller | File |
|---|---|---|
| `/api/v1/broker-session/kite/status` | `BrokerSessionStatusController` | [Consumer status source](../../src/main/java/com/marketdata/connectivity/session/BrokerSessionStatusController.java) |
| `/api/v1/calendar` | `TradingCalendarController` | [`calendar/controller/TradingCalendarController.java`](../../src/main/java/com/marketdata/calendar/controller/TradingCalendarController.java) |
| `/api/v1/connectivity` | `ConnectivityController` | [`connectivity/controller/ConnectivityController.java`](../../src/main/java/com/marketdata/connectivity/controller/ConnectivityController.java) |
| `/api/v1/instruments` | `InstrumentController` | [`instrument/controller/InstrumentController.java`](../../src/main/java/com/marketdata/instrument/controller/InstrumentController.java) |
| `/api/v1/subscriptions` | `SubscriptionController` | [`subscription/controller/SubscriptionController.java`](../../src/main/java/com/marketdata/subscription/controller/SubscriptionController.java) |
| `/api/v1/historical` | `HistoricalController` | [`historical/controller/HistoricalController.java`](../../src/main/java/com/marketdata/historical/controller/HistoricalController.java) |
| `/api/v1/historical/research-datasets` | `ResearchDatasetController` | [`historical/controller/ResearchDatasetController.java`](../../src/main/java/com/marketdata/historical/controller/ResearchDatasetController.java) |
| `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/exports` | `ExportController` | [`historical/controller/ExportController.java`](../../src/main/java/com/marketdata/historical/controller/ExportController.java) |
| `/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/lineage` | `DatasetLineageController` | [`historical/lineage/DatasetLineageController.java`](../../src/main/java/com/marketdata/historical/lineage/DatasetLineageController.java) |

Key operations per controller (see [`CLASS_CATALOG.md`](./CLASS_CATALOG.md) for full method lists):
- **BrokerSessionStatusController** reports local Kite session usability and generation.
- **TradingCalendarController**: market status, schedule lookup, expiry resolution, holiday listing, forced sync.
- **ConnectivityController**: connection status, operator-triggered reconnect.
- **InstrumentController**: manual master sync, active-master status, token/symbol lookup, option chain, rollback.
- **SubscriptionController**: active subscriptions, summary, manual subscribe/unsubscribe, forced reconciliation.
- **HistoricalController**: discovered/single-instrument backfill submission, job status/resume/cancel, reconciliation/failed-chunk reads, manifest get/publish, coverage, persisted-candle queries.
- **ResearchDatasetController**: paginated dataset/revision/constituent browsing, coverage/quality views, bounded revision-pinned historical queries.
- **ExportController**: async Parquet export request + status.
- **DatasetLineageController**: read-only revision lineage.

The scheduled BSS poll discovers the session on startup and reconciles generations during operation. `runWatchdogAudit()` retries when the current generation has yet to be attempted or a previous transport still occupies the available slots. Only the current generation can restore saved subscriptions, subject to the gateway claim and manifest.

## 2. Kafka consumers (`@KafkaListener`)

There is exactly **one** `@KafkaListener` in the entire application:

| Class | Topic | Behavior |
|---|---|---|
| `CandleCorrectionReconciliationConsumer` ([`historical/derivation/CandleCorrectionReconciliationConsumer.java`](../../src/main/java/com/marketdata/historical/derivation/CandleCorrectionReconciliationConsumer.java)) | `${marketdata.topics.candles-corrected:marketdata.candles.corrected}` (custom `correctionReconciliationContainerFactory`, configured in `historical/derivation/KafkaConsumerConfig.java`) | `onCorrection(...)` marks the corresponding 1-minute instrument/date partition stale in `StaleCandlePartitionService`. Malformed payloads are acknowledged and skipped; runtime failures are rethrown unacknowledged so Kafka redelivers. This is the trigger for the stale-partition → Flink re-derivation pipeline. |

All other inter-subsystem Kafka traffic (normalized ticks, candles, DLQs, archive, manifests, research-dataset revisions) is **produced** by this application and consumed only by the `flink-datalake` module or external systems — not consumed back into this JVM via `@KafkaListener`.

## 3. Scheduled jobs (`@Scheduled`)

| Class | Schedule | Purpose |
|---|---|---|
| `HolidaySyncScheduler` | cron `0 1 0 * * *` (Asia/Kolkata) | Nightly holiday/special-session refresh. |
| `MarketStateTransitionScheduler` | fixed rate `30000` ms | Detects market segment state transitions. |
| `WebSocketConnectionManagerImpl` | fixed delay `${marketdata.ingestion.heartbeat-interval:2000}` | Kite connection liveness watchdog audit. |
| `InstrumentMasterScheduler` | cron `0 0 8 * * MON-FRI` (Asia/Kolkata) | Daily instrument-master download/sync. |
| `ProviderInstrumentMappingSyncScheduler` | cron `0 5 8 * * MON-FRI` (Asia/Kolkata) | Daily Dhan instrument mapping re-sync. |
| `ProviderInstrumentMappingSyncScheduler` | cron `0 10 8 * * MON-FRI` (Asia/Kolkata) | Daily Angel One instrument mapping re-sync. |
| `SubscriptionMaintenanceScheduler` | cron `0 14 9 * * MON-FRI` (Asia/Kolkata) | Pre-market subscription warmup reconciliation. |
| `SubscriptionMaintenanceScheduler` | cron `0 */3 9-15 * * MON-FRI` (Asia/Kolkata) | Intraday subscription reconciliation. |
| `SubscriptionMaintenanceScheduler` | cron `0 35 15 * * MON-FRI` (Asia/Kolkata) | Post-market subscription cleanup. |
| `SubscriptionLifecycleManager` | fixed delay/rate `${marketdata.subscription.reconciliation-interval-ms:30000}` | Continuous subscription reconciliation + metrics. |
| `CandleCorrectionOutboxDispatcher` | fixed delay `${marketdata.candle.correction.outbox.sweep-interval-ms:15000}` | Sweeps/publishes pending candle-correction outbox rows. |
| `CandleWatermarkScheduler` | cron `1 * 9-15 * * MON-FRI` (Asia/Kolkata) | Advances the candle finalization watermark. |
| `HistoricalArchiveSpoolReplayEngine` | fixed delay `${marketdata.historical.archive.spool-replay-interval-ms:60000}` | Retries spooled historical archive Kafka events. |
| `HistoricalCoverageGapDetectionScheduler` | cron `0 20 8 * * MON-FRI` (Asia/Kolkata) | Weekly-day rolling coverage-gap reconciliation. |
| `ExportJobRecoveryScheduler` | fixed delay `${marketdata.historical.export.recovery.sweep-interval-ms:300000}` | Reclaims stuck `RUNNING` export jobs. |
| `DatasetManifestPublicationRecoveryScheduler` | fixed delay `${marketdata.historical.manifest.publication.sweep-interval-ms:300000}` | Retries pending/failed manifest publications. |
| `HistoricalBackfillHousekeepingScheduler` | fixed delay `${marketdata.historical.recovery-check-interval:60000}` | Periodic resume sweep for resumable backfill jobs. |
| `DerivationJobStatusPoller` | fixed delay `${marketdata.historical.derivation.flink.poll-interval-ms:15000}` | Polls Flink REST API for running derivation job status. |
| `StalePartitionReprocessingScheduler` | fixed delay `${marketdata.historical.derivation.reprocessing.sweep-interval-ms:30000}` | Submits derivation batches for pending stale partitions. |
| `ResearchDatasetRevisionPublicationRecoveryScheduler` | fixed delay `${marketdata.historical.research-dataset-revision.publication.sweep-interval-ms:300000}` | Retries pending/failed revision publications. |
| `AsyncTimescaleBatchWriter` | fixed delay `${marketdata.buffer.flush-interval:1000}` | Scheduled flush check for buffered ticks. |
| `HypertableLifecycleScheduler` | cron `0 0 17 * * MON-FRI` (Asia/Kolkata) | End-of-day Timescale hypertable compression/retention. |
| `PipelineConsistencyReconciliationService` | fixed delay `${marketdata.recovery.reconciliation.pipeline-check-interval-ms:60000}` | Pipeline-wide tick/candle/persistence count reconciliation. |
| `RecoveryLifecycleScheduler` | fixed delay `10000` ms | Periodic checkpoint flush. |
| `RecoveryLifecycleScheduler` | fixed delay `60000` ms | Periodic fallback disk-spool drain. |
| `RecoveryLifecycleScheduler` | cron `0 15 16 * * MON-FRI` (Asia/Kolkata) | Weekday EOD reconciliation run. |

## 4. Application lifecycle / event listeners (`@EventListener`, `@TransactionalEventListener`)

| Listener | Event | Purpose |
|---|---|---|
| `NormalizationPipelineListener.onRawQuotePacketDecoded` | `RawQuotePacket` | Bridges ingestion-decoded packets into the normalization pipeline. |
| `MultiTimeFrameAggregator.onClosedOneMinuteBar` | `CandleBar` (1-minute, finalized) | Rolls a closed 1-minute bar up into higher timeframes. |
| `CandleCorrectionPublishingListener.onCandleCorrectionCommitted` | `CandleCorrectionRecord` | `@TransactionalEventListener(AFTER_COMMIT)` — low-latency nudge to publish a committed correction. |
| `MarketDataPublishingServiceImpl.onCandleClosedEvent` | `CandleBar` | Persists then publishes a finalized candle (skips publication for synthetic candles). |
| `PersistenceEventListener.onNormalizedMarketEvent` | `EnrichedNormalizedEvent` | Routes a normalized tick to batch DB writer / Redis quote cache. |
| `WebSocketConnectionManagerImpl.onConnectionStateChanged` | `ConnectionStateChangedEvent` | Refreshes socket health and schedules recovery. |
| `DhanWebSocketConnectionManager.onApplicationReady` / `AngelOneWebSocketConnectionManager.onApplicationReady` | `ApplicationReadyEvent` | Starts the respective feed's connections if enabled. |
| `GapRecoveryEventListener.onConnectionStateChanged` | `ConnectionStateChangedEvent` | Triggers gap recovery after reconnection. |
| `KiteInstrumentMappingSyncService.onInstrumentMasterSynced` | `InstrumentMasterSyncedEvent` | Registers Kite instruments/derivatives with canonical mapping after a master sync. |
| `DhanInstrumentMappingSyncService.onApplicationReady` / `AngelOneInstrumentMappingSyncService.onApplicationReady` | `ApplicationReadyEvent` | Downloads/parses each provider's own instrument master on startup. |
| `CanonicalInstrumentIdResolver.onMappingChanged` | `MappingChangedEvent` | Updates the in-memory canonical-ID cache after a committed mapping change. |
| `RustMappingSyncService.onSidecarHealthy` | `RustSidecarHealthyEvent` | Pushes a mapping snapshot/delta once the Rust sidecar reports healthy. |
| `HistoricalBackfillHousekeepingScheduler.resumeInterruptedJobs` | `ApplicationReadyEvent` | Resumes interrupted backfill jobs at startup. |
| `RecoveryLifecycleScheduler.onApplicationReady` | `ApplicationReadyEvent` | Starts checkpoint/gap recovery at startup. |
| `ResearchDatasetRevisionPublicationEventListener.onPublicationRequested` | `ResearchDatasetRevisionPublicationRequested` | `@TransactionalEventListener(AFTER_COMMIT)` — starts reliable revision-event publication only after the writing transaction commits. |
| `InMemoryMarketObservationProvider.onTick` / `MarketContextProvider.onTick` | `NormalizedTick` | Update in-memory liquidity/market-context state used by adaptive subscription selection. |
| `SubscriptionServiceImpl` (various `on...` methods) | normalized market-data events | Persist observations / react to market data for subscription decisions. |

## 5. WebSocket frame handling (not a Spring MVC endpoint)

| Class | Trigger |
|---|---|
| `WebSocketFrameListener` ([`connectivity/websocket/WebSocketFrameListener.java`](../../src/main/java/com/marketdata/connectivity/websocket/WebSocketFrameListener.java)) | Low-level WebSocket client callbacks (`onOpen`/`onBinary`/`onText`/`onPing`/`onPong`/`onClose`/`onError`) from the Kite WebSocket connection. `onBinary` assembles complete binary frames and forwards them to the Rust bridge or directly into `MarketDataIngestionServiceImpl.handleIncomingBinaryFrame(...)` — the actual start of the real-time ingestion hot path. |

## 6. Application bootstrap

| Class | Role |
|---|---|
| `MarketDataServiceApplication` ([`MarketDataServiceApplication.java`](../../src/main/java/com/marketdata/MarketDataServiceApplication.java)) | `@SpringBootApplication` main class — `@EnableScheduling`, `@EnableAsync`, `@ConfigurationPropertiesScan`. The single process entry point (`public static void main(String[] args)`). |

## 7. Flink job main classes (`flink-datalake` module)

These are separate JVM processes submitted to a Flink cluster — not part of the main Spring Boot process.

| Class | Trigger | Description |
|---|---|---|
| `DataLakeArchiveJob` ([`job/DataLakeArchiveJob.java`](../../flink-datalake/src/main/java/com/marketdata/datalake/job/DataLakeArchiveJob.java)) | Always-on streaming job submitted via `flink run`; internally triggered by messages on `marketdata.historical.archive` | Archives historical/corrected candle records from Kafka into Iceberg, routing invalid records to a DLQ side output. |
| `DatasetDerivationJob` ([`job/DatasetDerivationJob.java`](../../flink-datalake/src/main/java/com/marketdata/datalake/job/DatasetDerivationJob.java)) | Bounded batch job submitted on-demand by `DerivationOrchestrationService`/`FlinkRestClient` (main module) | Derives multi-timeframe candles from archived 1-minute Iceberg rows. |
| `IcebergCompactionJob` ([`job/IcebergCompactionJob.java`](../../flink-datalake/src/main/java/com/marketdata/datalake/job/IcebergCompactionJob.java)) | Independently scheduled (e.g. Kubernetes CronJob or manual `flink run`) | Compacts small Iceberg files accumulated by continuous archival. |
| `SnapshotInspector` ([`job/SnapshotInspector.java`](../../flink-datalake/src/main/java/com/marketdata/datalake/job/SnapshotInspector.java)) | Subprocess invocation by `IcebergSnapshotInspectorClient` (main module) | Reports which Iceberg snapshot a completed derivation run committed. |
| `IcebergHistoricalQueryReader` ([`job/IcebergHistoricalQueryReader.java`](../../flink-datalake/src/main/java/com/marketdata/datalake/job/IcebergHistoricalQueryReader.java)) | Subprocess invocation by `IcebergHistoricalQueryClient` (main module), ultimately from `HistoricalDatasetQueryService` / `ResearchDatasetController` REST requests | Runs a bounded, snapshot-pinned Iceberg query. |
| `ParquetExportWriter` ([`job/ParquetExportWriter.java`](../../flink-datalake/src/main/java/com/marketdata/datalake/job/ParquetExportWriter.java)) | Subprocess invocation by `ParquetExportClient` (main module), ultimately from `ExportJobExecutionService` / `ExportController` REST requests | Writes a Parquet export file for a revision-pinned dataset query. |

---

See [`CLASS_CATALOG.md`](./CLASS_CATALOG.md) for full class details and [`COMPONENT_DEPENDENCY_MAP.md`](./COMPONENT_DEPENDENCY_MAP.md) for how these entry points connect to downstream subsystems.
