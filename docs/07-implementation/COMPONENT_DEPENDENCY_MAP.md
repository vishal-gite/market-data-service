# Component Dependency Map — Market Broker Data Cluster (MBDC)

This document shows how the major components/services depend on one another, split by subsystem because a single whole-system diagram would be unreadable. A recurring theme: **event-driven decoupling is pervasive** — many subsystems communicate via Spring `ApplicationEventPublisher`/`@EventListener` (shown as dashed arrows) rather than direct constructor injection (shown as solid arrows), and the two independently-built modules (main app, `flink-datalake`) never share a classpath, communicating only via Kafka, Postgres, and Iceberg (shown as dotted arrows).

Legend:
- `A --> B` : direct method call / constructor-injected dependency
- `A -.->|event| B` : Spring application event (`ApplicationEventPublisher` → `@EventListener`/`@TransactionalEventListener`)
- `A -..->|Kafka/DB/Iceberg| B` : cross-process communication via Kafka topic, shared Postgres table, Flink REST API, or Iceberg catalog

## 1. Real-time hot path: ingestion → normalization → quality → candle → publishing/persistence

```mermaid
flowchart TD
    WS[WebSocketFrameListener<br/>raw WS binary frames] --> MDIS[MarketDataIngestionServiceImpl]
    MDIS --> RB[IngestionRingBuffer]
    RB --> IW[IngestionWorker<br/>single FIFO decode dispatcher]
    IW --> DEC[KiteBinaryPacketDecoder]
    IW --> ROUTER[InstrumentPartitionRouter]
    ROUTER --> LANE[InstrumentLane x N<br/>per-instrument ordered]
    LANE --> ADAPTER[KiteMarketDataAdapter]
    ADAPTER -.->|event: RawQuotePacket| NPL[NormalizationPipelineListener]
    NPL --> NORM[MarketDataNormalizationServiceImpl]

    NORM --> RESOLVER[InstrumentResolver]
    NORM --> MAPPER[TickNormalizationMapper]
    NORM --> QUALITY[MarketDataQualityValidatorImpl]
    QUALITY --> RULES[QualityRule chain]
    QUALITY --> ANOMALY[AnomalyDetector]
    QUALITY --> DEDUP[TickDeduplicator]
    QUALITY -->|quarantine| DLQH[KafkaDlqQuarantineHandler]
    DLQH -..->|Kafka DLQ topic| EXTDLQ[(DLQ consumers)]

    NORM --> ATM[DynamicAtmOptionStrategy<br/>spot price update]
    NORM --> CANDLE[InMemoryCandleAggregator]
    NORM --> PUBSVC[MarketDataPublishingServiceImpl]
    NORM -.->|event: EnrichedNormalizedEvent| PERSIST[PersistenceEventListener]

    CANDLE --> BUFFER[RollingCandleBuffer]
    CANDLE --> LATEHANDLER[CandleCorrectionEngine<br/>implements LateTickHandler]
    CANDLE -.->|event: CandleBar closed| MTFA[MultiTimeFrameAggregator]
    CANDLE -.->|event: CandleBar closed| PUBSVC

    LATEHANDLER --> CANDLEREPO[JdbcCandleRepository]
    LATEHANDLER --> OUTBOX[(candle_correction_outbox table)]
    LATEHANDLER -.->|event: CandleCorrectionRecord AFTER_COMMIT| CORRLISTENER[CandleCorrectionPublishingListener]
    CORRLISTENER --> OUTBOXDISP[CandleCorrectionOutboxDispatcher]
    OUTBOXDISP -..->|Kafka marketdata.candles.corrected| CORRTOPIC[(Kafka: candles.corrected)]

    PUBSVC --> KAFKATICK[KafkaTickEventPublisher]
    PUBSVC --> KAFKADURABLE[KafkaDurableEventPublisher]
    PUBSVC --> SCHEMA[MarketEventSchemaRegistry]
    KAFKATICK -.->|circuit breaker| CB[PublisherCircuitBreaker]
    KAFKATICK -->|on failure| DLQSPOOL[FallbackDiskSpooler]

    PERSIST --> BATCHWRITER[AsyncTimescaleBatchWriter]
    PERSIST --> REDISWRITER[RedisQuoteCacheWriter]
    BATCHWRITER --> CHECKPOINT[CheckpointManager]
    BATCHWRITER -->|on DB failure| SPOOL2[disk spool]
```

## 2. Subscription & instrument master

```mermaid
flowchart TD
    MASTERSCHED[InstrumentMasterScheduler] --> MASTERSVC[InstrumentMasterServiceImpl]
    MASTERSVC --> PROVIDER[InstrumentProvider<br/>Kite/Dhan/AngelOne]
    MASTERSVC --> PARSER[StreamingCsvInstrumentParser]
    MASTERSVC --> VALIDATOR[DefaultInstrumentValidator]
    MASTERSVC --> INSTRUMENTREPO[JdbcInstrumentRepository]
    MASTERSVC --> RESOLVER2[InMemoryInstrumentResolver]
    MASTERSVC -.->|event: InstrumentMasterSyncedEvent| KITESYNC[KiteInstrumentMappingSyncService]

    MAPSCHED[ProviderInstrumentMappingSyncScheduler] --> DHANSYNC[DhanInstrumentMappingSyncService]
    MAPSCHED --> AOSYNC[AngelOneInstrumentMappingSyncService]
    DHANSYNC -.->|ApplicationReadyEvent too| CANONSVC[CanonicalInstrumentMappingServiceImpl]
    AOSYNC --> CANONSVC
    KITESYNC --> CANONSVC
    CANONSVC --> CANONREPO[JdbcCanonicalInstrumentRepository]
    CANONSVC --> MAPPINGREPO[JdbcProviderInstrumentMappingRepository]
    CANONSVC -.->|event: MappingChangedEvent| CANONRESOLVER[CanonicalInstrumentIdResolver]

    SUBSCHED[SubscriptionMaintenanceScheduler] --> SUBSVC[SubscriptionServiceImpl]
    LIFECYCLE[SubscriptionLifecycleManager] --> SUBSVC
    SUBSVC --> STRATEGIES[SubscriptionStrategy impls:<br/>BenchmarkIndexStrategy,<br/>DynamicAtmOptionStrategy,<br/>NearMonthFuturesStrategy]
    SUBSVC --> ADAPTIVE[AdaptiveSubscriptionSelectionEngine]
    ADAPTIVE --> DISCOVERY[InstrumentUniverseDiscovery]
    ADAPTIVE --> RANKING[LiquidityRankingEngine]
    ADAPTIVE --> BUDGET[SubscriptionBudgetManager]
    ADAPTIVE --> TIER[SubscriptionTierAssignmentEngine]
    ADAPTIVE --> ANTICHURN[AntiChurnSelectionManager]
    SUBSVC --> RECONCILER[SubscriptionReconciler]
    SUBSVC --> CAPACITY[SubscriptionCapacityManager]
    SUBSVC --> WSMANAGER2[WebSocketConnectionManager]
    SUBSVC --> SUBREPO[JdbcSubscriptionRepository]
    RESOLVER2 -.-> DISCOVERY
```

## 3. Connectivity, auth, calendar

```mermaid
flowchart TD
    AUTHSCHED[AuthSessionScheduler] --> KITEAUTH[KiteAuthServiceImpl]
    KITEAUTH --> TOKENREPO[JdbcAccessTokenRepository]
    KITEAUTH --> ENCRYPT[AesTokenEncryptionService]
    KITEAUTH -.->|event: KiteSessionAuthenticatedEvent| WSMANAGER[WebSocketConnectionManagerImpl]

    WSMANAGER --> RECONNECT[ReconnectManager]
    WSMANAGER --> HEALTHMON[ConnectionHealthMonitorImpl]
    WSMANAGER --> KITEWSCLIENT[KiteWebSocketClient]
    WSMANAGER -.->|event: ConnectionStateChangedEvent| GAPLISTENER[GapRecoveryEventListener]
    KITEWSCLIENT --> FRAMELISTENER[WebSocketFrameListener]

    DHANMGR[DhanWebSocketConnectionManager] -.->|ApplicationReadyEvent| DHANAUTH[DhanAuthServiceImpl]
    AOMGR[AngelOneWebSocketConnectionManager] -.->|ApplicationReadyEvent| AOAUTH[AngelOneAuthServiceImpl]

    LIVEREGISTRY[LiveProviderRegistry] --> KITEPROVIDER[KiteLiveMarketDataProvider]
    LIVEREGISTRY --> DHANPROVIDER[DhanLiveMarketDataProvider]
    LIVEREGISTRY --> AOPROVIDER[AngelOneLiveMarketDataProvider]
    KITEPROVIDER --> KITEAUTH
    KITEPROVIDER --> WSMANAGER

    CALSCHED[HolidaySyncScheduler] --> CALSVC[TradingCalendarServiceImpl]
    STATESCHED[MarketStateTransitionScheduler] --> CALSVC
    CALSVC --> SESSIONRESOLVER[MarketSessionResolver]
    CALSVC --> EXPIRYRESOLVER[DerivativeExpiryResolver]
    CALSVC --> CALEVENTPUB[MarketStateEventPublisher]
    CALEVENTPUB -.->|local event| EXTLISTENERS[market-state-aware components]
    CALEVENTPUB -..->|Kafka system-events topic| EXTSYS[(external consumers)]
```

## 4. Historical backfill & coverage

```mermaid
flowchart TD
    HISTCTRL[HistoricalController] --> HISTSVC[HistoricalDataServiceImpl]
    HISTCTRL --> MULTIENGINE[MultiInstrumentBackfillEngine]
    HISTSVC --> COORD[BackfillTaskCoordinator]
    MULTIENGINE --> COORD
    HOUSEKEEP[HistoricalBackfillHousekeepingScheduler] -.->|ApplicationReadyEvent| COORD

    COORD --> CHUNKER[HistoricalDateChunker]
    COORD --> WORKER[BackfillWorker]
    WORKER --> DATAPROVIDER[HistoricalDataProvider:<br/>KiteHistoricalClientImpl /<br/>DhanHistoricalClient]
    WORKER --> BACKFILLREPO[JdbcHistoricalBackfillRepository]
    BACKFILLREPO --> ARCHIVEPUB[HistoricalArchiveEventPublisher]
    WORKER --> COVERAGESVC[HistoricalCoverageGapDetectionService]
    WORKER --> MANIFESTSVC[DatasetManifestService]

    DATAPROVIDER --> RATELIMITER[HistoricalRateLimiter]
    DATAPROVIDER --> KITEAUTH2[KiteAuthService]

    ARCHIVEPUB -->|same DB transaction| OUTBOXREPO[HistoricalArchiveOutboxRepository<br/>historical_archive_outbox, V38]
    OUTBOXREPO --> OUTBOXDISPATCH[HistoricalArchiveOutboxDispatcher]
    OUTBOXDISPATCH -..->|Kafka marketdata.historical.archive| FLINKARCHIVE[flink-datalake: DataLakeArchiveJob]
    SPOOLER[HistoricalArchiveSpooler<br/>legacy, superseded - KI-44] --> REPLAYENGINE[HistoricalArchiveSpoolReplayEngine<br/>drains pre-existing spool files only]

    COVSCHED[HistoricalCoverageGapDetectionScheduler] --> COVERAGESVC
    COVERAGESVC --> COVERAGELEDGER[JdbcCoverageLedgerRepository]

    MANIFESTSVC --> MANIFESTPUB[KafkaDatasetManifestEventPublisher]
    MANIFESTRECSCHED[DatasetManifestPublicationRecoveryScheduler] --> MANIFESTSVC
    EXPORTRECSCHED[ExportJobRecoveryScheduler] --> EXPORTEXEC[ExportJobExecutionService]
    EXPORTCTRL[ExportController] --> EXPORTJOBSVC[ExportJobService]
    EXPORTCTRL --> EXPORTEXEC
    EXPORTEXEC --> PARQUETCLIENT[ParquetExportClient]
    PARQUETCLIENT -..->|subprocess| FLINKPARQUET[flink-datalake: ParquetExportWriter]
```

## 5. Research datasets, derivation & Flink orchestration

```mermaid
flowchart TD
    CORRCONSUMER[CandleCorrectionReconciliationConsumer<br/>only @KafkaListener] -..->|Kafka candles.corrected| CORRTOPIC2[(Kafka topic)]
    CORRCONSUMER --> STALESVC[StaleCandlePartitionService]

    STALESCHED[StalePartitionReprocessingScheduler] --> STALESVC
    STALESCHED --> CANONRESOLVER2[CanonicalInstrumentIdResolver]
    STALESCHED --> DERIVORCH[DerivationOrchestrationService]

    DERIVORCH --> SESSIONBOUNDARY[DerivationSessionBoundaryResolver]
    DERIVORCH --> JOBSVC[DatasetProcessingJobService]
    DERIVORCH --> FLINKCLIENT[FlinkRestClient]
    FLINKCLIENT -..->|REST API submit| FLINKDERIVE[flink-datalake: DatasetDerivationJob]
    FLINKDERIVE -..->|writes Iceberg snapshot| ICEBERG[(Iceberg table: historical.candles)]

    POLLER[DerivationJobStatusPoller] --> FLINKCLIENT
    POLLER --> JOBSVC
    POLLER --> SNAPINSPECTCLIENT[IcebergSnapshotInspectorClient]
    SNAPINSPECTCLIENT -..->|subprocess| FLINKSNAPSHOT[flink-datalake: SnapshotInspector]
    POLLER --> STALESVC

    REVISIONSVC[ResearchDatasetRevisionService] --> DATASETREPO[JdbcResearchDatasetRepository]
    REVISIONSVC --> REVISIONREPO[JdbcResearchDatasetRevisionRepository]
    REVISIONSVC --> CONSTITUENTREPO[JdbcResearchDatasetConstituentRepository]
    REVISIONSVC --> JOBSVC
    REVISIONSVC -.->|event AFTER_COMMIT: PublicationRequested| PUBLISTENER[ResearchDatasetRevisionPublicationEventListener]
    PUBLISTENER --> PUBSVC2[ResearchDatasetRevisionPublicationService]
    PUBSVC2 --> KAFKAREVPUB[KafkaResearchDatasetRevisionEventPublisher]
    PUBRECSCHED[ResearchDatasetRevisionPublicationRecoveryScheduler] --> PUBSVC2

    QUERYSVC[HistoricalDatasetQueryService] --> SNAPRESOLVER[RevisionSnapshotResolver]
    QUERYSVC --> ICEBERGQUERYCLIENT[IcebergHistoricalQueryClient]
    ICEBERGQUERYCLIENT -..->|subprocess, pinned snapshot| FLINKQUERY[flink-datalake: IcebergHistoricalQueryReader]
    FLINKQUERY -..->|reads| ICEBERG

    RESEARCHCTRL[ResearchDatasetController] --> DATASETREPO
    RESEARCHCTRL --> REVISIONREPO
    RESEARCHCTRL --> QUERYSVC
    LINEAGESVC[DatasetLineageService] --> REVISIONREPO
    LINEAGESVC --> CONSTITUENTREPO
    LINEAGESVC --> JOBSVC
```

## 6. Recovery, observability, persistence maintenance

```mermaid
flowchart TD
    RECOVLIFECYCLE[RecoveryLifecycleScheduler] -.->|ApplicationReadyEvent| RECOVSVC[MarketDataRecoveryServiceImpl]
    RECOVLIFECYCLE --> CHECKPOINTMGR[CheckpointManagerImpl]
    RECOVSVC --> GAPSVC[GapDetectionService]
    RECOVLIFECYCLE --> EODRECON[EodReconciliationService]

    PIPELINERECON[PipelineConsistencyReconciliationService] --> CHECKPOINTMGR

    HYPERTABLESCHED[HypertableLifecycleScheduler] --> HYPERTABLEREPO[HypertableMaintenanceRepository]
    COLDARCHIVER[GzipJsonlLocalArchiver] --> ARCHIVEMANIFESTREPO[ArchiveManifestRepository]

    HEALTHCONTRIB[MarketDataCompositeHealthContributor] --> INGESTHEALTH[IngestionBufferHealthIndicator]
    HEALTHCONTRIB --> KAFKAHEALTH[KafkaEgressHealthIndicator]
    HEALTHCONTRIB --> WSHEALTH[WebSocketLivenessHealthIndicator]
    HEALTHCONTRIB --> CLOCKHEALTH[ClockDriftHealthIndicator]
    HEALTHCONTRIB --> SPOOLHEALTH[FallbackSpoolHealthIndicator]
    HEALTHCONTRIB --> PROVIDERHEALTH[ProviderFreshnessHealthIndicator]
    KAFKAHEALTH --> CB2[PublisherCircuitBreaker]
    INGESTHEALTH --> RB2[IngestionRingBuffer]

    METRICSFACADE[MarketDataMetricsFacade] --> MICROMETER[(MeterRegistry / Prometheus)]
    ALERTDISPATCHER[MarketDataAlertDispatcher] --> SLACKCHANNEL[SlackAlertNotificationChannel]
```

## 7. Rust sidecar integration

```mermaid
flowchart TD
    LIFECYCLEMGR[RustSidecarLifecycleManager] --> SIDECARCLIENT[RustSidecarClient]
    LIFECYCLEMGR -.->|event: RustSidecarHealthyEvent| MAPPINGSYNC[RustMappingSyncService]
    MAPPINGSYNC -.->|event: MappingChangedEvent| MAPPINGSYNC
    SIDECARCLIENT -..->|control protocol over process channel| RUSTPROC[(Rust sidecar process)]
    FRAMELISTENER2[WebSocketFrameListener] -.->|optional raw frame forward| RUSTBRIDGE[RustFrameForwardingBridge]
    RUSTBRIDGE -..-> RUSTPROC
```

## 8. Cross-module boundary summary (no shared classpath)

```mermaid
flowchart LR
    subgraph MainApp["Main Spring Boot App"]
        ARCHIVEPUB2[HistoricalArchiveEventPublisher]
        DERIVORCH2[DerivationOrchestrationService]
        QUERYCLIENT[IcebergHistoricalQueryClient]
        EXPORTCLIENT2[ParquetExportClient]
        SNAPCLIENT[IcebergSnapshotInspectorClient]
    end
    subgraph FlinkModule["flink-datalake (independent Maven module)"]
        ARCHIVEJOB[DataLakeArchiveJob]
        DERIVEJOB[DatasetDerivationJob]
        COMPACTJOB[IcebergCompactionJob]
        QUERYREADER[IcebergHistoricalQueryReader]
        PARQUETWRITER[ParquetExportWriter]
        SNAPINSPECTOR[SnapshotInspector]
    end
    ARCHIVEPUB2 -.->|Kafka: marketdata.historical.archive| ARCHIVEJOB
    DERIVORCH2 -.->|Flink REST API job submission| DERIVEJOB
    DERIVEJOB -.->|shared Iceberg catalog| QUERYREADER
    ARCHIVEJOB -.->|shared Iceberg catalog| COMPACTJOB
    QUERYCLIENT -.->|subprocess + env vars| QUERYREADER
    EXPORTCLIENT2 -.->|subprocess + env vars| PARQUETWRITER
    SNAPCLIENT -.->|subprocess| SNAPINSPECTOR
```

---

## Known structural observations

- **Single Kafka consumer in the whole app**: `CandleCorrectionReconciliationConsumer` is the only `@KafkaListener`. Every other cross-component signal is either a direct Kafka *producer* (one-way, consumed by `flink-datalake` or external systems) or a local Spring application event.
- **Heavy reliance on events over direct calls** for subsystem boundaries (ingestion→normalization, auth→connectivity, instrument-sync→canonical-mapping, candle-correction→historical-derivation). This keeps subsystems loosely coupled but means a full call-graph trace requires knowing both the publisher and every `@EventListener`/`@TransactionalEventListener` for a given event type — there is no single compile-time-visible fan-out list.
- **`historical` is disproportionately large** (159 of 648 main-module files, ~25%) and contains what is effectively two cohesive sub-subsystems (core backfill/archive/coverage vs. dataset/derivation/query) that could arguably be split into separate top-level packages for navigability.
- **Deliberate duplicated DTOs across the module boundary** (`DerivationTaskSpecDto` in the main module mirrors `DerivationTaskSpec` in `flink-datalake`) — an intentional, documented pattern (no shared classpath), but it is a manual-sync point: a field rename in one side without updating the other would silently break interop without a compiler error, since the contract is only enforced by Jackson field-name matching at runtime.
- **Subprocess-based module boundary, not Flink-managed**: `IcebergHistoricalQueryReader`, `ParquetExportWriter`, and `SnapshotInspector` are Flink-free JARs invoked as plain OS subprocesses by the main app (not submitted to the Flink cluster), a different integration style from `DataLakeArchiveJob`/`DatasetDerivationJob` (submitted via Flink REST API). This is intentional (keeps AWS-SDK/Iceberg off the main app's classpath) but means the system has two distinct "call into flink-datalake" patterns to keep in mind when reasoning about deployment/operational failure modes.
- **Naming inconsistency**: the `historical` package uses `rateLimit` (lower camel case) alongside otherwise all-lowercase package names everywhere else in the codebase (`ratelimit` would be the conventional Java package-naming form).
- **No central "orchestrator" class for the correction→re-derivation loop** — it is assembled implicitly from `CandleCorrectionEngine` → Kafka → `CandleCorrectionReconciliationConsumer` → `StaleCandlePartitionService` → `StalePartitionReprocessingScheduler` → `DerivationOrchestrationService` → Flink → `DerivationJobStatusPoller` → `ResearchDatasetRevisionService`. This is architecturally sound (each step is independently retryable/idempotent) but means understanding the full correction lifecycle requires reading across `candle`, `historical.derivation`, and `historical.dataset` packages together — see [section 5](#5-research-datasets-derivation--flink-orchestration) above for the consolidated picture.

See [`CLASS_CATALOG.md`](./CLASS_CATALOG.md) for the classes referenced above and [`EXECUTION_ENTRY_POINTS.md`](./EXECUTION_ENTRY_POINTS.md) for the full list of triggers.
