# Service 1 (Market Data Service) — Complete Repository Inventory

**Scope:** `C:\Users\vshls\Downloads\market-data-service\market-data-service` (repo: `vishalsgite/market-data-service`), Service 1 of a 3-service Indian-equity/derivatives market-data platform.

**Audit type:** Read-only static inventory. No files outside `docs\service-1-audit\` were created, modified, or deleted. No destructive commands were run. Pre-existing uncommitted git changes in the working tree were left untouched and are not described or evaluated here.

**Evidence labels used throughout:**
- `VERIFIED_IN_SOURCE` — directly confirmed by reading the file(s) cited.
- `DOCUMENTED_NOT_LIVE_VERIFIED` — stated in prior docs/comments but not independently re-derived here from source, or describes expected runtime behavior that this static read cannot confirm actually executes correctly.
- `TEST_VERIFIED` — confirmed by reading an existing automated test, not by running it in this audit.
- `BLOCKED` — could not be verified in the time/scope available.
- `INFERRED` — reasonable conclusion from naming/structure/imports, not from reading full implementation logic.
- `RECOMMENDED` — this auditor's suggestion, not a statement about current repository state.

---

## 1. Module / Submodule Map

`VERIFIED_IN_SOURCE` (top-level listing via `Get-ChildItem`, each directory's purpose confirmed by reading at least one representative file):

| Directory | Purpose | Confirmed by |
|---|---|---|
| `src\main\java\com\marketdata\*` | The Spring Boot application itself (main module): 17 domain packages + `MarketDataServiceApplication.java` entry point. 523 main `.java` files, 92 test `.java` files. | `pom.xml` (`spring-boot-starter-parent` 3.3.2, Java 21), `MarketDataServiceApplication.java` |
| `src\main\resources\db\migration\` | 12 Flyway SQL migrations (V1–V12) defining the PostgreSQL/TimescaleDB schema. | File listing + `CREATE TABLE`/`ALTER TABLE` grep, Section 5 below |
| `src\main\resources\application.yml` | Primary Spring configuration: datasource, Redis, Kafka, Flyway, and the `marketdata.*` custom property tree (providers, ingestion, buffer, health, historical, subscription/selection, rust-sidecar, topics). | Full file read, Section 6 below |
| `rust\` | Cargo workspace ("data plane" sidecar): binary protocol decoders (Kite/Dhan/Angel One), a Kafka-publishing pipeline, dedup/validation/mapping/spool logic, and a standalone `sidecar` binary speaking a TCP/NDJSON control protocol to the Java process. 25 non-build `.rs` files across 5 crates (`kite-decoder`, `dhan-decoder`, `angel-decoder`, `data-plane`, `sidecar`); `rust\target\` holds build artifacts (excluded from the file count). | `rust\Cargo.toml` workspace members, `rust\sidecar\src\main.rs`/`protocol.rs`, Section 3 below |
| `flink-datalake\` | A separate Maven module: an Apache Flink streaming job (`DataLakeArchiveJob`) that reads the `marketdata.historical.archive` Kafka topic, validates/routes records, and writes to an Iceberg table (`historical.candles`) backed by a JDBC catalog, with a DLQ side-output back to Kafka. 14 main `.java` files + 5 test files (`flink-datalake\target\` excluded). | `flink-datalake\pom.xml`, `DataLakeArchiveJob.java`, Section 4 below |
| `docker\` | Postgres bootstrap SQL run at container init: `10-bootstrap.sql`, `11-iceberg-catalog.sql` (Iceberg JDBC catalog schema for the Flink job). | File listing + names |
| `infra\garage\` | Configuration for "Garage" (an S3-compatible object store) used as the Flink job's Iceberg/Parquet storage backend: `garage.toml`, `garage.toml.example`. | File listing; cross-referenced against `docker-compose.yml` `garage:` service |
| `docs\` | 45 existing Markdown documents from two prior completed documentation phases (Phase 1: historical-data-platform remediation; Phase 2: historical provider feasibility/compatibility) plus assorted architecture/status/reference docs. **Not redone here** — catalogued only, see Section 8. | File listing, Section 8 below |
| Root files | `Dockerfile` (multi-stage Maven build → `eclipse-temurin:21-jre` runtime image), `docker-compose.yml` (app + postgres + redis + kafka + garage + flink jobmanager/taskmanager/job-submit + associated named volumes), `pom.xml`, `mvnw`/`mvnw.cmd`, `README.md`, `HELP.md`, `SERVICE-1-IMPLEMENTATION-STATUS.md`. | Direct reads, Section 6 below |

**File counts** `VERIFIED_IN_SOURCE` (via `Get-ChildItem -Recurse -Filter *.java`):
- `src\main\java`: **523** files
- `src\test\java`: **92** files
- `rust\**\*.rs` excluding `rust\target\`: **25** files (34 total including vendored build-script output under `rust\target\debug\build\...` and `rust\target\release\build\...`, which are third-party crate (`serde`, `snap`) build artifacts, not project source)
- `flink-datalake\` (excluding `target\`): **14** main + **5** test `.java` files

---

## 2. Package-by-Package Inventory — `src\main\java\com\marketdata\*`

17 top-level packages were found (confirmed complete via full recursive directory listing): `auth`, `calendar`, `candle`, `common`, `config`, `connectivity`, `historical`, `ingestion`, `instrument`, `normalization`, `observability`, `persistence`, `publishing`, `quality`, `recovery`, `rustsidecar`, `subscription`. (One additional file, `MarketDataServiceApplication.java`, sits directly in `com.marketdata` as the Spring Boot entry point — `VERIFIED_IN_SOURCE`.)

File counts per package `VERIFIED_IN_SOURCE`:

| Package | Main files | Test files |
|---|---|---|
| instrument | 62 | 8 |
| subscription | 57 | 7 |
| connectivity | 52 | 20 |
| historical | 50 | 12 |
| observability | 31 | 5 |
| auth | 30 | 4 |
| recovery | 29 | 6 |
| publishing | 28 | 5 |
| common | 27 | 1 |
| calendar | 27 | 0 |
| ingestion | 24 | 3 |
| quality | 23 | 4 |
| candle | 22 | 5 |
| persistence | 21 | 4 |
| normalization | 16 | 3 |
| config | 15 | 1 |
| rustsidecar | 8 | 2 |
| *(root)* `MarketDataServiceApplication.java` | 1 | 0 |
| *(test-only)* `migration` | — | 1 (`FlywayMigrationVersionUniquenessTest.java`) |
| **Total** | **523** | **92** (includes some shared/support files not tallied above) |

> Package-level narrative below is synthesized from direct source reads (by this auditor and four parallel read-only sub-agent passes, one per package group) of the most architecturally significant classes in each package. Depth of reading varies by package size; see Section 9 for the explicit coverage ledger.

### 2.1 `auth`
**Path:** `src\main\java\com\marketdata\auth`

**Responsibility** `VERIFIED_IN_SOURCE`: Broker authentication and credential/session lifecycle for all three live providers. Kite uses a redirect/callback OAuth-like flow (`KiteAuthServiceImpl` validates the callback, exchanges the request token, encrypts and persists the access token, caches the session, checks expiry, and publishes `KiteSessionAuthenticatedEvent`). Angel One and Dhan use separate, provider-appropriate flows (TOTP-based login and static access tokens respectively) via their own service contracts.

**Key classes:**
| Class | File | Purpose | Key methods |
|---|---|---|---|
| `KiteAuthService` | `auth\service\KiteAuthService.java` | Kite auth contract | `generateLoginUrl()`, `processCallback(...)`, `getValidDecryptedAccessToken()`, `validateCurrentSession()`, `revokeSession()` |
| `KiteAuthServiceImpl` | `auth\service\KiteAuthServiceImpl.java` | Implements Kite callback processing, token persistence/encryption, session caching | same as above |
| `KiteAuthController` | `auth\controller\KiteAuthController.java` | REST endpoints for Kite login/callback/status/revoke | `redirectToLogin()`, `getLoginUrl()`, `handleCallback(...)`, `getStatus()`, `revokeSession()` |
| `AngelOneAuthService` | `auth\service\AngelOneAuthService.java` | Angel One session contract (in-memory session, refresh, invalidate) | `hasConfiguredCredentials()`, `getOrCreateSession()`, `login()`, `refresh()`, `invalidateSession()` |
| `DhanAuthService` | `auth\service\DhanAuthService.java` | Static-token Dhan credential contract | `getAccessToken()`, `hasUsableCredentials()`, `markCredentialsRejected(int)` |
| `AccessTokenRepository` | `auth\repository\AccessTokenRepository.java` | Persistence contract for auth sessions | `findActiveSession(String)`, `save(AuthSession)`, `deactivateAll(String)` |
| `AesTokenEncryptionService` | `auth\service\AesTokenEncryptionService.java` | Encrypts/decrypts stored tokens | `INFERRED` from class name + `config.security.AesEncryptionConfig` wiring |

**Dependencies:** Spring `@Service`/`@RestController`/`@Transactional`; `config.application.ApplicationProperties`. `VERIFIED_IN_SOURCE`.

**Callers:** `connectivity` (Kite/Dhan/Angel One providers and managers consume auth state/events), `historical` (Kite historical client reuses the Kite auth token). `VERIFIED_IN_SOURCE` via cross-package import grep.

### 2.2 `calendar`
**Path:** `src\main\java\com\marketdata\calendar`

**Responsibility** `VERIFIED_IN_SOURCE`: NSE trading-calendar and market-session-state rules. `TradingCalendarServiceImpl` syncs holidays/special sessions, resolves trading days and derivative expiries, computes current session state, and publishes `MarketStateTransitionEvent`. `MarketSessionResolver` converts a given instant to IST and determines the session state against holiday/special-session/standard-timing data.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `TradingCalendarService` / `...ServiceImpl` | `calendar\service\` | Public calendar operations (session state, trading day math, expiry resolution, holiday sync) |
| `MarketSessionResolver` | `calendar\resolver\MarketSessionResolver.java` | IST-based session-state resolution |
| `TradingDayCalculator` | `calendar\resolver\TradingDayCalculator.java` | Prev/next trading-day and is-trading-day logic |
| `DerivativeExpiryResolver` | `calendar\resolver\DerivativeExpiryResolver.java` | Resolves theoretical→actual expiry dates | 
| `TradingCalendarRepository` / `JdbcTradingCalendarRepository` | `calendar\repository\` | Holiday/special-session persistence |
| `TradingCalendarController` | `calendar\controller\TradingCalendarController.java` | REST: status, schedule, expiry resolution, holiday sync |
| `HolidaySyncScheduler`, `MarketStateTransitionScheduler` | `calendar\scheduler\` | Scheduled holiday refresh and session-state transition polling |

**Dependencies:** `config.kafka.KafkaTopicProperties`, `observability.tracing.KafkaTraceHeaders` (in `MarketStateEventPublisher`). `VERIFIED_IN_SOURCE`.

**Callers:** `historical` (backfill scheduling), `recovery` (EOD reconciliation), `observability` (provider freshness health indicator). `VERIFIED_IN_SOURCE` via import grep. 0 dedicated test files — see Section 7.

### 2.3 `candle`
**Path:** `src\main\java\com\marketdata\candle`

**Responsibility** `VERIFIED_IN_SOURCE`: In-memory OHLCV candle aggregation from normalized ticks, multi-timeframe bucketing, late-tick correction, and candle persistence contracts. `InMemoryCandleAggregator` assigns ticks to time buckets and finalizes buckets once a watermark threshold passes; `CandleCorrectionEngine` re-corrects an already-closed/persisted candle when a late tick arrives, persisting a `CandleCorrectionRecord` and publishing a correction event.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `CandleAggregator` / `InMemoryCandleAggregator` | `candle\aggregator\` | `processTick(NormalizedTick)`, `finalizeClosedBuckets(Instant, TimeFrame)` |
| `MultiTimeFrameAggregator` | `candle\aggregator\MultiTimeFrameAggregator.java` | Fans a 1m candle out to 5m/15m aggregates |
| `RollingCandleBuffer` | `candle\builder\RollingCandleBuffer.java` | Concurrent-map bucket storage, eviction, last-finalized-candle tracking |
| `CandleBar` | `candle\model\CandleBar.java` | Immutable candle record incl. `createSyntheticGap(...)` factory |
| `CandleRepository` / `JdbcCandleRepository` | `candle\repository\` | `upsert`, `upsertBatch`, `findHistoricalRange`, `saveCorrection` |
| `CandleCorrectionEngine` | `candle\correction\CandleCorrectionEngine.java` | `handleLateArrivingTick(NormalizedTick, CandleKey)` |
| `CandleWatermarkScheduler` | `candle\scheduler\CandleWatermarkScheduler.java` | Scheduled trigger for bucket finalization |

**Dependencies:** `common.models.NormalizedTick`, `recovery.checkpoint.CheckpointManager`, instrument/publishing/observability types (in `CandleCorrectionPublishingListener`). `VERIFIED_IN_SOURCE`.

**Callers:** `historical`, `recovery`, `persistence` (entity mapper), `publishing` (serializers/Kafka publishers), `normalization` (aggregator dependency). `VERIFIED_IN_SOURCE`.

### 2.4 `common`
**Path:** `src\main\java\com\marketdata\common`

**Responsibility** `VERIFIED_IN_SOURCE`: Shared domain records/enums/constants/exceptions/utilities with no Spring dependency of their own — the vocabulary layer used throughout the rest of the application (`NormalizedTick`, `QuoteSnapshot`, `OrderBookDepth`, `ContractKey`, IST time helpers, fast ASCII/byte parsing utilities).

**Key classes:** `NormalizedTick` (`common\models\NormalizedTick.java`) — the canonical normalized-tick record; `QuoteSnapshot` (`common\models\QuoteSnapshot.java`); `OrderBookDepth` (`common\models\OrderBookDepth.java`, max 5 levels/side); `ContractKey` (`common\models\ContractKey.java`, `isOption()`/`isFuture()`); `IndianMarketTimeUtils` (`common\time\IndianMarketTimeUtils.java`); `FastNumberUtils` / `FastByteUtils` (`common\utils\`).

**Dependencies:** `normalization.model.TimestampSource` (the one inbound dependency found from `common` into another domain package — `NormalizedTick` references it). `VERIFIED_IN_SOURCE`.

**Callers:** Nearly every other package (`candle`, `connectivity`, `historical`, `normalization`, `persistence`, `publishing`, `quality`, `recovery`, `subscription`) imports `common` types — it is the most widely depended-upon package in the codebase. `VERIFIED_IN_SOURCE`.

### 2.5 `config`
**Path:** `src\main\java\com\marketdata\config`

**Responsibility** `VERIFIED_IN_SOURCE`: Central Spring configuration: validated `marketdata.*` properties, async/virtual-thread executor, Kafka producer factories, HikariCP datasource, Redis connection/template, Jackson, scheduling, security filter chain, AES encryption config, WebSocket client config.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `ApplicationProperties` | `config\application\ApplicationProperties.java` | Validated record binding of the entire `marketdata.*` tree incl. per-provider config validity checks (`isDhanHistoricalConfigurationValid()`, etc.) |
| `AsyncConfig` | `config\application\AsyncConfig.java` | Virtual-thread executor + async exception handler |
| `KafkaProducerConfig` | `config\kafka\KafkaProducerConfig.java` | Tick vs. durable producer factories/templates with explicit reliability settings |
| `DataSourceConfig` | `config\database\DataSourceConfig.java` | Hikari-backed primary `DataSource` bean |
| `RedisConfig` | `config\redis\RedisConfig.java` | Pooled Lettuce connection factory + JSON `RedisTemplate` |
| `WebSecurityConfig` | `config\security\WebSecurityConfig.java` | Stateless security filter chain, public endpoint matchers, service-token filter placement |

**Dependencies:** Spring `@Configuration`/`@ConfigurationProperties`/`@EnableAsync`/`@EnableWebSecurity`; Kafka, Jackson, HikariCP, Lettuce, Jakarta validation libraries. `VERIFIED_IN_SOURCE`.

**Callers:** `ApplicationProperties` is consumed broadly (`auth`, `connectivity`, `historical`, `ingestion`, `instrument`, and others) — it is the second-most widely depended-upon package after `common`. `VERIFIED_IN_SOURCE`.

### 2.6 `connectivity`
**Path:** `src\main\java\com\marketdata\connectivity` (52 files — second-largest package)

**Responsibility** `VERIFIED_IN_SOURCE`: Live WebSocket connectivity to all three brokers (Kite, Dhan, Angel One): connection lifecycle/state management, reconnection policy, heartbeat/liveness health monitoring, subscription replay on reconnect, provider-specific binary frame listeners/clients, and the bridge that forwards raw frames into the Rust sidecar (or, when the sidecar is disabled, presumably directly into Java ingestion — see `rust\RustFrameForwardingBridge`).

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `WebSocketConnectionManager` / `WebSocketConnectionManagerImpl` | `connectivity\manager\` | Kite connection lifecycle: start/stop, reconnect, subscription replay, reacts to `KiteSessionAuthenticatedEvent`/connection-state events |
| `AngelOneWebSocketConnectionManager`, `DhanWebSocketConnectionManager` | `connectivity\manager\` | Provider-specific equivalents |
| `LiveMarketDataProvider` (+ Kite/Dhan/AngelOne impls) | `connectivity\provider\` | Provider-neutral contract: `providerId()`, `isEnabled()`, `isConnected()`, `isAuthenticated()`, `capabilities()` |
| `LiveProviderRegistry` | `connectivity\provider\LiveProviderRegistry.java` | Aggregates all registered `LiveMarketDataProvider` beans `INFERRED` |
| `ConnectionHealthMonitor` / `Impl` | `connectivity\health\` | `inspect`, `inspectAll`, `auditLiveness` |
| `RustFrameForwardingBridge` | `connectivity\rust\RustFrameForwardingBridge.java` | Forwards captured raw WebSocket frames to the Rust sidecar lifecycle manager (22.4 KB file; read partially — see Section 9) |
| `KiteWebSocketClient` / `JavaNetKiteWebSocketClient` (+ Dhan/AngelOne equivalents) | `connectivity\websocket\` | Low-level WebSocket client implementations |

**Dependencies:** `config.application.ApplicationProperties`, `auth` services/events, `subscription` model/repository, `observability.health`, `ingestion.service`. `VERIFIED_IN_SOURCE`.

**Callers:** `ingestion` (frame forwarding target), `subscription` (connection allocation), `normalization`/`recovery`/`observability` reference connectivity health/state types. `VERIFIED_IN_SOURCE`.

### 2.7 `historical`
**Path:** `src\main\java\com\marketdata\historical` (50 files)

**Responsibility** `VERIFIED_IN_SOURCE`: Historical candle retrieval and backfill orchestration. `HistoricalDataServiceImpl` validates instrument identity/availability, submits/resumes/cancels backfill jobs, and supports synchronous gap-fill fetches; `BackfillTaskCoordinator`/`MultiInstrumentBackfillEngine` chunk and schedule jobs bounded by configured concurrency; provider-specific clients (`KiteHistoricalClientImpl`, `DhanHistoricalClient`) and an archive/spool subsystem (`HistoricalArchiveEventPublisher`, `HistoricalArchiveSpooler`) feed the Flink data-lake pipeline (Section 4) fire-and-forget after the primary TimescaleDB write succeeds (`DOCUMENTED_NOT_LIVE_VERIFIED`, per comment in `DataLakeArchiveJob.java`).

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `HistoricalDataService` / `Impl` | `historical\service\` | `submitBackfillJob`, `getJobStatus`, `resumeBackfillJob`, `cancelBackfillJob`, `fetchMissingGapSynchronously` |
| `BackfillTaskCoordinator` | `historical\backfill\BackfillTaskCoordinator.java` | Job creation/scheduling, outstanding-job bound, resume/cancel |
| `MultiInstrumentBackfillEngine` | `historical\backfill\MultiInstrumentBackfillEngine.java` | Resolves underlying/derivative discovery requests into submitted jobs |
| `HistoricalMarketDataProvider` | `historical\client\HistoricalMarketDataProvider.java` | Provider-neutral contract, `isEntitlementActive()` |
| `KiteHistoricalClientImpl`, `DhanHistoricalClient` | `historical\client\`, `historical\dhan\` | Provider-specific historical REST clients |
| `HistoricalController` | `historical\controller\HistoricalController.java` | REST: trigger backfill (direct/discovered), job status, coverage, candle query |
| `HistoricalArchiveEventPublisher` / `Spooler` / `SpoolReplayEngine` | `historical\archive\` | Fire-and-forget publication of persisted candles to the archive Kafka topic consumed by `flink-datalake` |

**Dependencies:** `instrument` (repository/models), `candle` (models/repository), `calendar` (expiry resolver), `instrument.canonical` (archive publishing). `VERIFIED_IN_SOURCE`.

**Callers:** `recovery` (gap recovery/EOD reconciliation uses historical services). `VERIFIED_IN_SOURCE`.

### 2.8 `ingestion`
**Path:** `src\main\java\com\marketdata\ingestion` (24 files)

**Responsibility** `VERIFIED_IN_SOURCE`: Accepts raw binary WebSocket frames, wraps them as envelopes, buffers them in a ring buffer, decodes Kite binary frames into typed raw quote packets (single-threaded decode by design, per in-code comment, to preserve per-instrument ordering), and routes decoded packets into instrument-partitioned ordering lanes for downstream normalization.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `MarketDataIngestionService` / `Impl` | `ingestion\service\` | `handleIncomingBinaryFrame`, `handleIncomingBinarySlice`, `getLiveIngestionStats` |
| `IngestionPipeline` | `ingestion\pipeline\IngestionPipeline.java` | Lifecycle: wires ring buffer, decoder, dispatcher, partition router; `start()`/`stop()` |
| `KiteBinaryPacketDecoder` | `ingestion\parser\KiteBinaryPacketDecoder.java` | Parses Kite binary frames → `List<RawQuotePacket>` |
| `InstrumentPartitionRouter` | `ingestion\routing\InstrumentPartitionRouter.java` | Routes decoded packets to per-instrument lanes |
| `MarketDataAdapter` | `ingestion\adapter\MarketDataAdapter.java` | Downstream-facing contract: `routeRawPacket(RawQuotePacket)` |
| `BoundedQueueIngestionBuffer` / `IngestionRingBuffer` | `ingestion\buffer\` | Backpressure-bounded buffering |

**Dependencies:** `config.application.ApplicationProperties` for sizing; receives frames from `connectivity`. `VERIFIED_IN_SOURCE`.

**Callers:** `connectivity` WebSocket frame listeners call `MarketDataIngestionService`; `normalization` is the downstream consumer of routed packets (relationship via `MarketDataAdapter`, not directly confirmed by this pass — `INFERRED`, flagged for follow-up in Section 9).

### 2.9 `instrument`
**Path:** `src\main\java\com\marketdata\instrument` (62 files — largest package)

**Responsibility** `VERIFIED_IN_SOURCE`: Manages provider instrument masters (download/parse/validate/version/activate) and canonical cross-provider instrument identity. `InstrumentMasterServiceImpl` downloads a provider's instrument stream, parses/validates it, persists a new version, activates it, and reloads the in-memory resolver (with rollback support). The `canonical` subpackage separately maintains a canonical-instrument-ID registry mapping each provider's native instrument ID to one canonical ID, with full-snapshot and incremental-delta sync support (consumed by the Rust sidecar — see 2.16/Section 3) and mapping-change events.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `InstrumentMasterServiceImpl` | `instrument\service\InstrumentMasterServiceImpl.java` | `initializeCacheOnStartup`, `syncMasterDaily`, `getCurrentActiveVersion`, `rollbackToVersion` |
| `InstrumentRepository` | `instrument\repository\InstrumentRepository.java` | Versioned master/derivative/instrument persistence contract |
| `InstrumentResolver` / `InMemoryInstrumentResolver` | `instrument\resolver\` | `resolveByToken`, `resolveOptionContract`, `resolveNearestFuture`, `reloadCache` |
| `CanonicalInstrumentMappingServiceImpl` | `instrument\canonical\CanonicalInstrumentMappingServiceImpl.java` | `registerMapping`, `resolveCanonicalId`, `buildFullSnapshot`, `buildDeltaSince`, `currentSyncVersion` |
| `StreamingCsvInstrumentParser` | `instrument\parser\StreamingCsvInstrumentParser.java` | Streaming CSV parse of instrument master into instruments + derivatives |
| `InstrumentProvider` (+ Kite/Dhan/AngelOne impls) | `instrument\provider\` | `getSourceUrl()`, `downloadInstrumentsStream()` |
| `DhanScripMasterParser`, `AngelOneScripMasterParser` | `instrument\dhan\`, `instrument\angelone\` | Provider-specific scrip-master parsing |

**Dependencies:** `config.application` (provider mapping sync config), `connectivity.angelone`/`connectivity.dhan` (provider-specific identifiers/segments). `VERIFIED_IN_SOURCE`.

**Callers:** `historical`, `subscription`, `normalization`, `persistence` (canonical ID resolver). `VERIFIED_IN_SOURCE`. 8 test files cover only a fraction of this 62-file package — see Section 7.

### 2.10 `normalization`
**Path:** `src\main\java\com\marketdata\normalization` (16 files)

**Responsibility** `VERIFIED_IN_SOURCE`: Converts raw provider-specific quote packets into enriched, canonical `NormalizedTick` events. `MarketDataNormalizationServiceImpl` resolves the instrument, invokes `TickNormalizationMapper`, validates via `quality`, updates ATM-option-strategy state, routes valid ticks into candle aggregation and publishing, and emits an `EnrichedNormalizedEvent` for local `@EventListener` consumers (notably `persistence`).

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `MarketDataNormalizationServiceImpl` | `normalization\service\MarketDataNormalizationServiceImpl.java` | `normalizeAndRoute(RawQuotePacket)` — the central orchestration method of the whole live pipeline |
| `TickNormalizationMapper` / `DefaultTickNormalizationMapper` | `normalization\mapper\` | `mapToNormalizedEvent(RawQuotePacket, Instrument, Instant)` |
| `TimestampNormalizer` / `ExchangeTimestampNormalizer` | `normalization\timestamp\` | Resolves exchange vs. ingress timestamps per tick type |
| `PriceUnitConverter` / `SegmentPriceUnitConverter` | `normalization\unit\` | Wire-price → normalized-price scale conversion, tick-size quantization |

**Dependencies:** `ingestion` (raw packets/types), `instrument` (resolver/model), `candle` (aggregator), `common`, `observability` (metrics/tracing/logging), `publishing`, `quality`, `subscription`. This is the single most cross-cutting package by import fan-out. `VERIFIED_IN_SOURCE`.

**Callers:** No external package was found importing `normalization` classes directly in the whole-tree import scan (`VERIFIED_IN_SOURCE` negative finding); its output event is consumed by `persistence` via Spring's `@EventListener` mechanism rather than a direct import — meaning this package's consumers are event-driven, not compile-time dependents.

### 2.11 `observability`
**Path:** `src\main\java\com\marketdata\observability` (31 files)

**Responsibility** `VERIFIED_IN_SOURCE`: Operational visibility: Micrometer metrics facade, latency tracking, Actuator health indicators per subsystem (clock drift, fallback spool, ingestion buffer, Kafka egress, provider freshness, WebSocket liveness), structured/JSON logging helpers with sensitive-data masking, trace-context propagation, and a throttled alert dispatcher with pluggable notification channels (Slack implemented).

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `MarketDataMetricsFacade` | `observability\metrics\MarketDataMetricsFacade.java` | `incrementTicksIngested`, `incrementQualityDrops`, `recordStageLatency`, `recordE2eLatency` |
| `MarketDataAlertDispatcher` | `observability\alert\MarketDataAlertDispatcher.java` | Throttles + logs + dispatches `OperationalAlert`s via `AlertNotificationChannel` |
| `MarketDataCompositeHealthContributor` | `observability\health\MarketDataCompositeHealthContributor.java` | Aggregates per-subsystem `SubsystemHealthIndicator`s as an Actuator `CompositeHealthContributor` |
| `SensitiveDataMaskingConverter` | `observability\logging\SensitiveDataMaskingConverter.java` | Logback converter masking secrets in log output `INFERRED` from name |
| `TraceContext` / `TraceContextHolder` | `observability\tracing\` | Request/pipeline trace-ID propagation |

**Dependencies:** Micrometer `MeterRegistry`, SLF4J/Logback, Spring Actuator health contributor SPI. Reaches into `publishing` (circuit-breaker/spool health), `ingestion` (buffer health), `calendar`/`connectivity` (provider freshness). `VERIFIED_IN_SOURCE`.

**Callers:** `connectivity`, `normalization`, `persistence`, `recovery`, `candle` — observability is consumed essentially everywhere for metrics/tracing/logging. `VERIFIED_IN_SOURCE`.

### 2.12 `persistence`
**Path:** `src\main\java\com\marketdata\persistence` (21 files)

**Responsibility** `VERIFIED_IN_SOURCE`: Fans each `EnrichedNormalizedEvent` (via `@EventListener`) into (a) a Redis latest-quote cache write and (b) a buffered, batched TimescaleDB tick write. `AsyncTimescaleBatchWriter` asynchronously drains buffered batches to the Timescale repository; on DB failure it falls back to a durable disk spool, and on unrecoverable spool failure it preserves what fits in a bounded buffer and fails stop (per in-code comment reasoning, not independently load-tested here). Also owns cold-storage archival (`GzipJsonlLocalArchiver`) and TimescaleDB hypertable lifecycle scheduling.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `PersistenceEventListener` | `persistence\writer\PersistenceEventListener.java` | `onNormalizedMarketEvent(EnrichedNormalizedEvent)` — maps and fans event to cache + tick writer |
| `AsyncTimescaleBatchWriter` | `persistence\writer\AsyncTimescaleBatchWriter.java` | `bufferTickForPersistence`, `flushPendingBatches`, `drainAllRemaining`, `spoolBatchToDisk` |
| `TimescaleTickRepository` / `JdbcTimescaleTickRepository` | `persistence\repository\` | `batchInsertTicks`, `findTicksByTokenAndTimeRange`, `streamTicksByTimeRange` |
| `RedisQuoteCacheWriter` | `persistence\writer\RedisQuoteCacheWriter.java` | Latest-quote Redis cache writes |
| `ColdStorageArchiver` / `GzipJsonlLocalArchiver` | `persistence\archive\` | Local gzip/JSONL cold-storage archival `INFERRED` from names |
| `HypertableLifecycleScheduler` | `persistence\archive\HypertableLifecycleScheduler.java` | Scheduled TimescaleDB hypertable maintenance |

**Dependencies:** `common`, `normalization` (enriched event), `observability` (metrics), `recovery` (checkpoint), `candle` (candle model), `instrument` (canonical ID resolver). `VERIFIED_IN_SOURCE`.

**Callers:** `recovery` (spool replay/persistence coordination imports persistence types). `VERIFIED_IN_SOURCE`.

### 2.13 `publishing`
**Path:** `src\main\java\com\marketdata\publishing` (28 files)

**Responsibility** `VERIFIED_IN_SOURCE`: Builds and publishes typed market-data events (normalized ticks, finalized candles, candle corrections, system events) to Kafka through a schema-validated envelope, with partition-key resolution, a circuit breaker guarding publish attempts, and a disk-spool DLQ fallback for failed publishes.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `MarketDataPublishingService` / `Impl` | `publishing\service\` | `publishNormalizedTick`, `publishFinalizedCandle`, `publishSystemEvent` |
| `KafkaEventPublisher<T>` (+ `KafkaTickEventPublisher`, `KafkaDurableEventPublisher`, `KafkaCandleCorrectionEventPublisher`) | `publishing\kafka\` | Typed `publish(MarketEventEnvelope<T>)` per event category |
| `PublisherCircuitBreaker` | `publishing\circuitbreaker\PublisherCircuitBreaker.java` | `allowExecution`, `recordSuccess`, `recordFailure`, `getState` |
| `FallbackDiskSpooler` | `publishing\dlq\FallbackDiskSpooler.java` | `spoolToFile`, failure/success counters |
| `MarketEventSchemaRegistry` | `publishing\schema\MarketEventSchemaRegistry.java` | `validateOrThrow(MarketEventEnvelope<T>)` |
| `PartitionKeyResolver` | `publishing\kafka\PartitionKeyResolver.java` | Deterministic per-instrument Kafka partition key |

**Dependencies:** Kafka clients, Micrometer; `candle` types. `VERIFIED_IN_SOURCE`.

**Callers:** `candle.correction`, `recovery.gap`/`recovery.replay`/`recovery.reconciliation`, `quality.quarantine` (DLQ path), `observability.health` (spool/circuit-breaker health). `VERIFIED_IN_SOURCE`.

### 2.14 `quality`
**Path:** `src\main\java\com\marketdata\quality` (23 files)

**Responsibility** `VERIFIED_IN_SOURCE`: Validates each normalized tick via an ordered chain of `QualityRule`s (price bounds, monotonic volume, OI sanity, spread integrity, timestamp freshness), spike/anomaly detection, and tick deduplication; returns a `QualityCheckResult` and routes rejected ticks to a `QuarantineHandler` (Kafka-DLQ-backed implementation reuses `publishing`'s DLQ path).

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `MarketDataQualityValidator` / `Impl` | `quality\validator\` | `validate(NormalizedTick, String[, Instrument])` |
| `QualityRule` (+ `PriceBoundsRule`, `MonotonicVolumeRule`, `OpenInterestSanityRule`, `SpreadIntegrityRule`, `TimestampFreshnessRule`) | `quality\rule\` | `evaluate(NormalizedTick, TickSanityState)` |
| `AnomalyDetector` / `SpikeFilter` | `quality\anomaly\` | `detectSpike(NormalizedTick, TickSanityState)` |
| `TickDeduplicator` / `MemoryBoundedTickDeduplicator` | `quality\deduplication\` | `isDuplicate`, `recordAccepted` |
| `QuarantineHandler` / `KafkaDlqQuarantineHandler` | `quality\quarantine\` | `handleQuarantine(NormalizedTick, List<QualityViolationRecord>, String)` |

**Dependencies:** `publishing` (DLQ, metrics, partition-key, envelope types via `KafkaDlqQuarantineHandler`). `VERIFIED_IN_SOURCE`.

**Callers:** `normalization.service.MarketDataNormalizationServiceImpl` is the sole confirmed direct caller. `VERIFIED_IN_SOURCE`.

### 2.15 `recovery`
**Path:** `src\main\java\com\marketdata\recovery` (29 files)

**Responsibility** `VERIFIED_IN_SOURCE`: Tracks stream-progress checkpoints per instrument, detects and records data gaps, performs startup/manual gap recovery, replays historical windows or disk-spooled data, and reconciles pipeline/candle results end-of-day. `RecoveryLifecycleScheduler` drives startup recovery, periodic checkpoint flush, spool draining, and scheduled EOD reconciliation.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `MarketDataRecoveryService` / `Impl` | `recovery\service\` | `triggerManualGapRecovery`, `reconcileInstrumentForDate`, `triggerSpoolReplay`, `triggerHistoricalStreamReplay` |
| `CheckpointManager` / `Impl` | `recovery\checkpoint\` | `recordTickProgress`, `recordCandleProgress`, `getCheckpoint`, `flushDirtyCheckpoints` |
| `GapDetectionService` | `recovery\gap\GapDetectionService.java` | `detectAndRecoverGaps`, `recoverTokenGap` |
| `ReplayEngine` / `HistoricalStreamReplayEngine` / `SpoolReplayEngine` | `recovery\replay\` | `replayHistoricalWindow`, `drainAndReplayDiskSpool` |
| `EodReconciliationService` | `recovery\reconciliation\EodReconciliationService.java` | `reconcileTradingDay(LocalDate, long)` |

**Dependencies:** JDBC (`NamedParameterJdbcTemplate`); `publishing`, `subscription`. `VERIFIED_IN_SOURCE`.

**Callers:** `candle.scheduler.CandleWatermarkScheduler` and `persistence.writer.AsyncTimescaleBatchWriter` both use `CheckpointManager`. `VERIFIED_IN_SOURCE`.

### 2.16 `rustsidecar`
**Path:** `src\main\java\com\marketdata\rustsidecar` (8 files — fully read)

**Responsibility** `VERIFIED_IN_SOURCE`: Optional (`marketdata.rust-sidecar.enabled`, default `false`) Java-side bridge to the external Rust sidecar process. `RustSidecarLifecycleManager` starts/stops the sidecar binary, monitors its health via periodic heartbeats, and only marks it `isReadyForProductionFrames()` after an initial full mapping snapshot succeeds following a `RustSidecarHealthyEvent`. `RustSidecarClient` is a TCP-loopback, NDJSON (newline-delimited JSON), request/response client with a correlation-ID-keyed dispatcher (`ControlMessage`/`SidecarMessage` sealed-type hierarchies) that deliberately separates ambient `Heartbeat` messages from request/response completion so a heartbeat can never be consumed in place of a real reply (documented defect-fix per class Javadoc). `RustMappingSyncService` listens for `instrument.canonical.MappingChangedEvent` and pushes incremental deltas, falling back to a full snapshot if the sidecar rejects a delta due to version mismatch.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `RustSidecarClient` | `rustsidecar\client\RustSidecarClient.java` | TCP/NDJSON client; `connect`, `sendHandshakeAndAwait`, `sendAndAwait`, `isConnected`, `close` |
| `RustSidecarLifecycleManager` | `rustsidecar\lifecycle\RustSidecarLifecycleManager.java` | `start`, `stop`, `currentState`, `isReadyForProductionFrames`, `forwardRawFrames`, `pushMappingSnapshot`, `pushMappingDelta` |
| `RustSidecarProperties` | `rustsidecar\config\RustSidecarProperties.java` | Validated config: binary path, TCP host/port, Kafka brokers, timeouts, restart policy |
| `RustSidecarEnabledCondition` | `rustsidecar\lifecycle\RustSidecarEnabledCondition.java` | Conditional bean activation gate |
| `RustMappingSyncService` | `rustsidecar\mapping\RustMappingSyncService.java` | Full-snapshot/incremental-delta mapping push on change or sidecar-healthy events |
| `ControlMessage` | `rustsidecar\protocol\ControlMessage.java` | Java→Rust sealed message set, mirrors `rust\sidecar\src\protocol.rs::ControlMessage` |
| `SidecarMessage` | `rustsidecar\protocol\SidecarMessage.java` | Rust→Java sealed message set + `correlationId()` |

**Interface mechanism with Rust** `VERIFIED_IN_SOURCE`: TCP loopback (127.0.0.1:7878 by default per `application.yml`), newline-delimited JSON, protocol version 2 (handshake-checked). This is a **control-plane only** channel (handshake, mapping snapshot/delta, heartbeats, raw-frame batch dispatch for processing, shutdown) — the actual per-tick decode→Kafka-publish hot path runs entirely inside the Rust process once frames are handed off (`DOCUMENTED_NOT_LIVE_VERIFIED`, per `rust\sidecar\src\protocol.rs` module doc comment).

**Dependencies:** `instrument.canonical` (mapping snapshot/delta/change-event types). `VERIFIED_IN_SOURCE`.

**Callers:** `connectivity.rust.RustFrameForwardingBridge` imports the lifecycle manager, healthy event, and `SidecarMessage`. `VERIFIED_IN_SOURCE`.

### 2.17 `subscription`
**Path:** `src\main\java\com\marketdata\subscription` (57 files — second-largest; `selection\` is the dominant subpackage)

**Responsibility** `VERIFIED_IN_SOURCE`: Manages the set of instruments actively subscribed on each live WebSocket connection: desired-vs-current reconciliation, per-connection capacity/slot allocation, manual subscribe/unsubscribe, and reconnect-time subscription restoration. The `selection\` subpackage implements adaptive, budget-and-liquidity-aware contract selection for options/futures: discovers candidate contracts, scores them against market context/liquidity/regime (`MarketRegime`, volatility bands), ranks and tiers them under a configured budget, applies anti-churn hysteresis (cooldown/dwell/promotion-demotion thresholds), and audits every selection decision.

**Key classes:**
| Class | File | Purpose |
|---|---|---|
| `SubscriptionService` / `Impl` | `subscription\service\` | `executeReconciliation`, `subscribeManual`, `unsubscribeManual`, `restoreActiveSubscriptionsOnReconnect` |
| `SubscriptionRepository` / `JdbcSubscriptionRepository` | `subscription\repository\` | `upsert(Batch)`, `findAllActive`, `updateStatusBatch`, `countActiveSubscriptions` |
| `SubscriptionReconciler` | `subscription\manager\SubscriptionReconciler.java` | `computeReconciliationPlan(...)` |
| `SubscriptionCapacityManager` | `subscription\manager\SubscriptionCapacityManager.java` | `validateCapacity`, `allocateConnectionId`, `releaseConnectionSlot` |
| `AdaptiveSubscriptionSelectionEngine` | `subscription\selection\AdaptiveSubscriptionSelectionEngine.java` | `evaluate()` — the core adaptive selection run |
| `AntiChurnSelectionManager` | `subscription\selection\AntiChurnSelectionManager.java` | Applies cooldown/dwell/hysteresis stability rules |
| `LiquidityRankingEngine`, `CoverageConstraintEvaluator`, `DynamicStrikeRangeCalculator` | `subscription\selection\` | Candidate scoring, coverage caps, dynamic strike-range sizing |

**Dependencies:** JDBC; `connectivity.manager` types (connection allocation); `instrument`/market-data domain types; `SelectionProperties` (bound from the large `marketdata.rust-sidecar.selection.*` config tree in `application.yml`). `VERIFIED_IN_SOURCE`.

**Callers:** `connectivity.manager.WebSocketConnectionManagerImpl` (subscription model/repository), `normalization.service.MarketDataNormalizationServiceImpl` (`DynamicAtmOptionStrategy`), `recovery.service.MarketDataRecoveryServiceImpl` / `recovery.gap.GapRecoveryEventListener` (subscription records/repository). `VERIFIED_IN_SOURCE`.

---

## 3. Rust Module Inventory (`rust\`)

`VERIFIED_IN_SOURCE` (Cargo workspace manifest + direct reads of `sidecar/src/main.rs` header, `sidecar/src/protocol.rs` in full, `data-plane/src/lib.rs`, `kite-decoder/src/lib.rs`, `angel-decoder/src/lib.rs`, `dhan-decoder/src/lib.rs` module headers).

Workspace (`rust\Cargo.toml`): `members = ["kite-decoder", "data-plane", "sidecar", "dhan-decoder", "angel-decoder"]`.

| Crate | Files | Purpose |
|---|---|---|
| `kite-decoder` | `src/decoder.rs`, `src/lib.rs`, `src/model.rs`, `tests/parity.rs`, `benches/decode_bench.rs` | Decodes Kite Connect's binary WebSocket quote format into a provider-neutral `RawQuotePacket`-equivalent model (`model.rs`). Exposes `pub fn decode`. |
| `dhan-decoder` | `src/decoder.rs`, `src/lib.rs`, `tests/packets.rs`, `benches/decode_bench.rs` | Decodes the DhanHQ v2 Live Market Feed binary format (Ticker/Prev-Close/Quote/OI/Full packet/Feed-Disconnect layouts), transcribed and cross-checked against Dhan's official docs and Python SDK per header comment. Produces the **same** `kite_decoder::RawQuotePacket` model so the sidecar dispatches through one shared call shape regardless of provider. |
| `angel-decoder` | `src/decoder.rs`, `src/lib.rs`, `tests/packets.rs`, `benches/decode_bench.rs` | Decodes Angel One SmartAPI "WebSocket Streaming 2.0" binary responses (LTP/Quote/Snap-Quote modes; 20-level DEPTH mode explicitly NOT decoded — undocumented/reverse-engineered-only per header comment). |
| `data-plane` | `src/canonical.rs`, `dedup.rs`, `kafka_publisher.rs`, `lib.rs`, `mapping.rs`, `metrics.rs`, `pipeline.rs`, `spool.rs`, `validation.rs`, `bin/publish_demo.rs`, `benches/mapping_bench.rs` | The shared decode→canonicalize→validate→dedup→publish pipeline (`pub use pipeline::{Outcome, Pipeline}`), the provider-instrument-token→canonical-ID `mapping` table (snapshot/delta updatable), Kafka publishing, and a disk `spool` fallback. This is the actual per-tick hot path referenced in Section 2.16. |
| `sidecar` | `src/main.rs` (32.7 KB — read in part only, see Section 9), `src/protocol.rs` | The standalone binary: owns the TCP/NDJSON control-channel server (protocol in `protocol.rs`, `PROTOCOL_VERSION = 2`), dispatches `ControlMessage`s (`Handshake`, `MappingSnapshot`, `MappingDelta`, `ProcessRawFrames`, `GenerateSyntheticLoad` [test/benchmark only], `Ping`, `Shutdown`) to the `data-plane` pipeline per request's declared `provider` field, and replies with `SidecarMessage`s (`HandshakeAck/Rejected`, `MappingSnapshotAck`, `MappingDeltaAck/Rejected`, periodic `Heartbeat`, `BatchResult`, `Overloaded`, `Error`, `ShuttingDown`). |

**Interface to Java** `VERIFIED_IN_SOURCE`: Java never originates or decodes market data itself when the sidecar is enabled — it owns the provider WebSocket connections (`connectivity` package) and forwards raw bytes verbatim to Rust (`connectivity.rust.RustFrameForwardingBridge` → `rustsidecar.lifecycle.RustSidecarLifecycleManager` → `rustsidecar.client.RustSidecarClient`) over the TCP/NDJSON control channel described above. The bridge classes in `com.marketdata.rustsidecar.protocol` (`ControlMessage`, `SidecarMessage`) are Java mirrors of `rust\sidecar\src\protocol.rs`'s Rust enum definitions, hand-kept in sync (no shared schema/codegen was found — `VERIFIED_IN_SOURCE` negative finding, i.e., this is a manually-maintained protocol contract, a durability risk worth flagging).

**Note:** `rustsidecar.enabled: false` by default in `application.yml` — whether the sidecar path is the actual production path vs. an optional/experimental acceleration path is `BLOCKED` (requires runtime/deployment-config confirmation outside this static audit's scope; prior docs, e.g. `docs\S1_RUST_DATA_PLANE.md`, should be consulted but were not re-verified here per the "don't redo prior phases" instruction).

---

## 4. Flink-Datalake Module Inventory (`flink-datalake\`)

`VERIFIED_IN_SOURCE` (direct reads of `DataLakeArchiveJob.java` and `HistoricalCandleIcebergSchema.java` in full; other classes confirmed only by name/listing — see Section 9).

| Class | File | Purpose |
|---|---|---|
| `DataLakeArchiveJob` | `job\DataLakeArchiveJob.java` | The Flink job's `main()`: builds a `KafkaSource<ParsedEnvelope>` on topic `marketdata.historical.archive` (env `ARCHIVE_TOPIC`), routes through `RecordRouter` (valid → main stream, invalid → DLQ side-output), assigns bounded-out-of-orderness watermarks on `bucket_start_time`, converts to `Row` via `ArchiveRecordRowConverter`, and writes to an Iceberg table via `FlinkSink.forRow(...)`. DLQ side-output is published back to Kafka (`ARCHIVE_DLQ_TOPIC`, default `marketdata.historical.archive.dlq`). Configured for exactly-once checkpointing (`CheckpointingMode.EXACTLY_ONCE`), bounded restart (`fixedDelayRestart(5, 30s)`), and `RETAIN_ON_CANCELLATION` externalized checkpoints. |
| `RecordRouter` | `job\RecordRouter.java` | `ProcessFunction` that independently re-validates each parsed record and splits valid vs. invalid (DLQ) via a Flink side-output tag. "Never trust the producer blindly" per `DataLakeArchiveJob` class Javadoc. |
| `HistoricalCandleIcebergSchema` | `iceberg\HistoricalCandleIcebergSchema.java` | Defines the Iceberg table `historical.candles` (namespace `historical`): 20 fields incl. `record_id`, `canonical_instrument_id`, `provider`, `provider_instrument_token`, `exchange`, `segment`, `trading_symbol`, `candle_interval`, `bucket_start_time`/`bucket_end_time` (`timestamptz`), OHLC as `decimal(18,4)` (no floating point for prices, per codebase-wide convention noted in the class doc), `volume` (long, required), `open_interest` (long, optional), `source_job_id`, `source_chunk_id`, `ingested_at`, `schema_version`. |
| `IcebergBootstrapConfig` / `IcebergCatalogBootstrap` | `iceberg\` | JDBC-catalog (`org.apache.iceberg.jdbc.JdbcCatalog`) bootstrap: creates the namespace/table once at job startup via a short-lived direct catalog connection, separate from the per-task `CatalogLoader` used by the sink. |
| `ArchiveCandleRecord`, `ArchiveRecordValidator`, `DlqEvent` | `model\` | Domain record for an archived candle, its independent validation logic, and the DLQ event shape. |
| `ArchiveRecordDeserializationSchema`, `DlqEventSerializationSchema`, `ArchiveJsonMapper`, `ParsedEnvelope` | `serde\` | Kafka-source deserialization (JSON → `ParsedEnvelope`), DLQ-sink serialization, shared Jackson mapper. |
| `ArchiveRecordRowConverter`, `ArchiveRowTableSchema` | `sink\` | Converts `ArchiveCandleRecord` → Flink `Row` in the exact column order required by `HistoricalCandleIcebergSchema`; defines the matching `RowTypeInfo`/Iceberg `Schema` pairing used by `FlinkSink.forRow(...)`. |

**Kafka topic(s) consumed:** `marketdata.historical.archive` (configurable via `ARCHIVE_TOPIC` env var). `VERIFIED_IN_SOURCE`.
**Kafka topic(s) produced:** `marketdata.historical.archive.dlq` (DLQ side-output only; configurable via `ARCHIVE_DLQ_TOPIC`). `VERIFIED_IN_SOURCE`.
**Sink:** Apache Iceberg table `historical.candles`, JDBC catalog, Parquet file format (`INFERRED` — Iceberg's default/typical file format; not explicitly set in the code read), physically stored on "Garage" (S3-compatible object store, per `docker-compose.yml` `garage:` service and `infra\garage\garage.toml`). `VERIFIED_IN_SOURCE` for the catalog/table; `INFERRED` for Parquet-as-file-format and Garage-as-physical-backend wiring (not traced through `IcebergBootstrapConfig`'s warehouse-location property in this pass).

**Decoupling from the live S1 pipeline** `VERIFIED_IN_SOURCE` (explicit class Javadoc in `DataLakeArchiveJob`): this job only reads from Kafka and writes to Iceberg/Kafka; it is never in the synchronous path of live tick processing or historical backfill chunk persistence — `historical.archive.HistoricalArchiveEventPublisher` publishes fire-and-forget only after the TimescaleDB write has already succeeded.

Test coverage: `IcebergCatalogBootstrapTest`, `DataLakeArchiveJobIntegrationTest`, `ArchiveRecordValidatorTest`, `ArchiveRecordDeserializationSchemaTest`, plus a `WindowsSafeLocalFileSystem` test-support helper (suggesting the integration test specifically works around a Windows file-system limitation, likely for local Flink MiniCluster testing). `VERIFIED_IN_SOURCE` (file listing; test bodies not read).

---

## 5. Database Migrations Inventory (`src\main\resources\db\migration\`)

`VERIFIED_IN_SOURCE` (file listing + grep of `CREATE TABLE`/`ALTER TABLE`/`CREATE INDEX` statements per file; full statement bodies were not all read — column lists beyond what's shown below are `INFERRED` as "additional columns not enumerated here" where a file's grep hit count suggests more content).

| File | Purpose | Key tables/columns |
|---|---|---|
| `V1__initial_schema.sql` | Foundational schema: exchange calendar, raw ticks, 1-minute candles, instrument master. | `exchange_holidays`, `special_trading_sessions`, `market_ticks` (adds `tick_id UUID`, `system_ingress_time`, `market_depth JSONB`; composite PK `(time, instrument_token, tick_id)`), `market_candles_1m` (adds `timeframe`, `is_synthetic`; composite PK `(bucket, instrument_token, timeframe)`), `instrument_master_versions`, `exchange_instruments`. |
| `V2__market_candles.sql` | TimescaleDB compression settings + candle-correction tracking. | `ALTER TABLE market_ticks/market_candles_1m SET (...)` (compression), new table `candle_corrections` with index `candle_corrections_token_bucket_idx`. |
| `V3__instrument_master.sql` | Derivative contract modeling + instrument lookup indexes. | `derivative_contracts`, indexes `exchange_instruments_version_symbol_idx`, `exchange_instruments_token_idx`, `instrument_master_versions_status_idx`, `derivative_contracts_version_underlying_expiry_idx`. |
| `V4__auth_subscriptions_and_calendar.sql` | Auth session storage + active subscriptions + calendar extension. | `auth_session_tokens` (idx `auth_session_provider_active_created_idx`), `active_subscriptions` (idx `active_subscriptions_status_priority_idx`), `ALTER TABLE special_trading_sessions`. |
| `V5__recovery_and_reconciliation.sql` | Stream-recovery bookkeeping. | `stream_checkpoints`, `data_gap_records` (idx `data_gap_records_status_detected_idx`), `eod_reconciliation_reports` (idx `eod_reconciliation_reports_date_token_idx`). |
| `V6__historical_backfill_and_archive.sql` | Backfill job tracking + archive manifests. | `historical_backfill_jobs` (idx on token/created, state/updated), `historical_chunk_executions` (idx on job), `archive_manifests` (idx `archive_manifests_verified_lookup_idx`). |
| `V7__historical_candle_provenance.sql` | Adds provenance/source tracking to candles and backfill, plus discovery indexes. | `ALTER TABLE market_candles_1m` (provenance columns), `ALTER TABLE historical_backfill_jobs`, indexes `market_candles_1m_source_token_bucket_idx`, `derivative_contracts_backfill_discovery_idx`, `exchange_indices_backfill_symbol_idx`/`...name_idx`. |
| `V8__adaptive_subscription_selection.sql` | Adaptive subscription-selection audit trail. | `ALTER TABLE active_subscriptions` (contract-identity/master-version columns + indexes), `subscription_selection_runs`, `subscription_selection_decisions` (3 indexes: by run, identity+time, token+time). |
| `V9__persist_aggregate_order_quantities.sql` | Adds aggregate order-quantity columns to ticks. | `ALTER TABLE market_ticks` (adds columns — exact names not individually grepped; `INFERRED` as buy/sell aggregate quantity fields matching `NormalizedTick.totalBuyQuantity/totalSellQuantity`). |
| `V10__dhan_historical_instrument_mappings.sql` | Dhan-specific historical instrument-token mapping table. | `dhan_historical_instrument_mappings`. |
| `V11__canonical_instrument_mapping.sql` | Canonical cross-provider instrument identity (the schema backing `instrument.canonical`). | `canonical_instruments` (idx `canonical_instruments_lookup_idx`), `provider_instrument_mappings` (2 indexes: canonical, lookup), `mapping_sync_log`. |
| `V12__tick_canonical_identity_and_retention.sql` | Links raw ticks to canonical instrument identity + adds a time-based index supporting retention queries. | `ALTER TABLE market_ticks` (canonical-identity column), index `market_ticks_canonical_time_idx`. |

No `V13+` migrations were found. `VERIFIED_IN_SOURCE`.

A dedicated test, `FlywayMigrationVersionUniquenessTest.java` (`src\test\java\com\marketdata\migration\`), exists to guard against duplicate/colliding Flyway version numbers — `TEST_VERIFIED` by file presence; test body/assertions not read in this pass.

---

## 6. Configuration Files Inventory

### 6.1 `src\main\resources\application.yml` — `VERIFIED_IN_SOURCE` (full file read)

Top-level sections: `spring`, `marketdata`, `management`.

| Section | Representative keys |
|---|---|
| `spring.datasource` (+ `.hikari`) | `url`, HikariCP pool sizing (`maximum-pool-size: 25`), `connection-timeout: 5000` (tuned down from 20000ms per in-file comment, to fail over to disk-spool faster during a DB outage) |
| `spring.data.redis` | `host`, `port`, `password`, `timeout: 2000ms` |
| `spring.kafka` | `bootstrap-servers`, `producer.acks: 1`, `batch-size`, `linger-ms`, `compression-type: snappy`; comment notes TLS/SASL support added in Phase 3 via `spring.kafka.security.*`/`ssl.*`/`properties.sasl.*`, off by default |
| `spring.flyway` | `enabled: true`, `baseline-on-migrate: true`, `locations: classpath:db/migration` |
| `marketdata.provider.kite` | `api-key`, `api-secret`, `redirect-url`, `encryption-key`, `max-websocket-connections: 1`, `max-tokens-per-connection: 3000`, `historical-max-requests-per-second: 3` |
| `marketdata.provider.dhan` | `enabled: false` (default), `live-feed-enabled`, `subscription-mode: QUOTE`, `max-websocket-connections: 5`, `max-tokens-per-connection: 5000`, `instruments-url` |
| `marketdata.provider.angel-one` | `live-feed-enabled: false` (default), `totp-secret`, `subscription-mode: QUOTE`, `max-websocket-connections: 1`, `max-tokens-per-connection: 1000` |
| `marketdata.ingestion` | `worker-threads: 4`, `ring-buffer-size: 65536`, `lane-queue-capacity: 4096`, `lane-submit-timeout: 50ms` |
| `marketdata.buffer` | `batch-flush-size: 1000`, `flush-interval: 1000` |
| `marketdata.health` | `stale-tick-threshold: 15s`, `reconnect-backoff-min/max` |
| `marketdata.historical` | `enabled: true`, `underlying/options/futures.enabled`, `backfill.{batch-size,max-concurrent-requests,retry-attempts,max-chunk-days}`, `archive.fallback-spool-dir` |
| `marketdata.subscription` | `options.atm-wing-count: 10`, `reconciliation-interval-ms: 30000` |
| `marketdata.rust-sidecar` | `enabled: false` (default), `binary-path`, `bind-port: 7878`, `default-topic: marketdata.rust.sidecar.live`, `max-restart-attempts: 5` |
| `marketdata.rust-sidecar.selection.*` | `universe` (underlyings NIFTY/BANKNIFTY, benchmark symbols), `expiry` (nearest/next/monthly caps), `strike` (`policy: HYBRID`, wing counts), `coverage` (`max-options-per-underlying: 48`), `budget` (tiered caps), `regime` (VIX bands), `anti-churn` (cooldown/dwell/thresholds), `modes` (per-tier subscription mode), `ranking` (weighted factors) |
| `marketdata.topics` | `normalized-ticks`, `candles-1m/5m/15m`, `candles-corrected`, `quality-dlq`, `system-events` — the full Kafka topic map |
| `management.endpoints/endpoint/metrics` | Actuator exposure (`health,info,metrics,prometheus`), readiness group includes `db,redis,marketDataHealth,dhanHistoricalProvider`, Prometheus export enabled |

### 6.2 `pom.xml` — `VERIFIED_IN_SOURCE`
Parent: `spring-boot-starter-parent` **3.3.2**. `java.version`: **21**. Artifact: `market-data-service`, version `1.0.0-SNAPSHOT`.
Key dependencies: `spring-boot-starter-web`, `spring-boot-starter-data-jdbc`, `spring-boot-starter-data-redis`, `spring-boot-starter-validation`, `spring-boot-starter-actuator`, `spring-kafka`, `postgresql` (driver), `flyway-core` + `flyway-database-postgresql`, `kiteconnect` (Zerodha's official Kite SDK), `bucket4j-core` (rate limiting), `micrometer-registry-prometheus`, `jackson-datatype-jsr310`, `spring-boot-starter-security`. Test-scope: `spring-boot-starter-test`, `spring-kafka-test`, `postgresql`/`kafka` Testcontainers modules (`INFERRED` from artifactId naming), `commons-pool2`. Build plugin: `spring-boot-maven-plugin`, `maven-compiler-plugin`.

### 6.3 `Dockerfile` — `VERIFIED_IN_SOURCE`
Multi-stage: Stage 1 `maven:3.9.9-eclipse-temurin-21` builds the jar (`./mvnw -B -DskipTests package`, with a prior `dependency:go-offline` layer for caching). Stage 2 `eclipse-temurin:21-jre` runtime, non-root user (`uid 10001`), copies `app.jar`, exposes port `8080`.

### 6.4 `docker-compose.yml` — `VERIFIED_IN_SOURCE` (service names only; service bodies not all individually read)
Services: `app` (the Spring Boot service), `postgres`, `redis`, `kafka`, `garage` (S3-compatible object store for the data lake), `flink-checkpoint-dir-init`, `flink-jobmanager`, `flink-taskmanager`, `flink-datalake-job-submit`. Named volumes: `postgres-data`, `redis-data`, `kafka-data`, `tick-spool-data`, `tick-emergency-spool-data`, `kafka-spool-data`, `archive-staging-data`, `garage-meta-data`, `garage-object-data`, `flink-checkpoint-data`.

### 6.5 Other config artifacts — `VERIFIED_IN_SOURCE` (listing only)
`docker\postgres\10-bootstrap.sql`, `docker\postgres\11-iceberg-catalog.sql` (Iceberg JDBC catalog schema, consumed by the `flink-datalake` module's `IcebergCatalogBootstrap`); `infra\garage\garage.toml` + `garage.toml.example` (Garage object-store node config); `.env` / `.env.example` at repo root (not read — likely holds the secrets referenced via `${...}` placeholders throughout `application.yml`).

---

## 7. Test Inventory

`VERIFIED_IN_SOURCE` (full recursive listing of `src\test\java\com\marketdata\*`).

| Package | Test files | Assessment |
|---|---|---|
| connectivity | 20 | Well-tested relative to its 52 main files; covers both provider-specific (Angel One/Dhan/Kite) protocol-type tests, connection managers, and WebSocket client/listener tests. |
| historical | 12 | Covers archive spool/replay, backfill worker/engine, date chunking, both Kite and Dhan historical clients, and the JDBC repository. Reasonable coverage of its 50 main files, though `historical\dhan\` rate-limiter and several model classes appear untested by name. |
| instrument | 8 | **Thin relative to size** — only 8 tests for 62 main files; covers Angel One/Dhan mapping-sync + scrip-master parsers, canonical mapping service, CSV parser, and resolver identity, but the large `canonical\` subpackage (25 files) and `service\`/`scheduler\` subpackages have minimal direct coverage visible by name. |
| subscription | 7 | **Thin relative to size** — 7 tests for 57 main files, almost entirely in `selection\`-adjacent areas (adaptive policy, anti-churn, dynamic ATM) plus repository/mode-registry/reconciler/lifecycle; most of the ~20-file `selection\` subpackage (ranking, coverage, budget, discovery classes individually) has no dedicated test file by name. |
| recovery | 6 | Covers checkpoint manager/repository (incl. a dedicated Postgres-backed test), gap detection, pipeline-consistency reconciliation, spool replay. Reasonable coverage for 29 main files. |
| candle | 5 | Covers in-memory + multi-timeframe aggregation, candle correction (incl. a Postgres-backed test), and the watermark scheduler. Reasonable for 22 main files. |
| observability | 5 | Covers provider-freshness and WebSocket-liveness health indicators, JSON-lines encoding, rolling-file appender, Kafka trace headers — a sampling of 31 main files, with the `alert\` and `metrics\` subpackages appearing untested by name. |
| publishing | 5 | Covers fallback spooler, tick publisher, partition-key resolver, schema registry, and the publishing service — a reasonable core-path sample of 28 main files; circuit-breaker and candle-correction/durable publishers appear untested by name. |
| quality | 4 | Covers spike filter, DLQ quarantine handler, concurrency, and partial-quote validation — thin for 23 main files; individual `QualityRule` implementations (price bounds, monotonic volume, OI sanity, spread integrity, timestamp freshness) have no per-rule test file by name. |
| persistence | 4 | Covers tick batch buffer, Timescale repository (integration), async batch writer, Redis cache writer — a reasonable core-path sample of 21 main files. |
| auth | 4 | Covers Kite controller + token-exchange exception, Angel One and Dhan auth service impls — **Kite's own service implementation (`KiteAuthServiceImpl`) and the token-encryption/validator classes appear untested by name**, a notable gap for the most security-sensitive package. |
| ingestion | 3 | Covers Kite binary decoder, ingestion-worker batch isolation, partition-router ordering — thin for 24 main files; the pipeline/dispatcher and buffer implementations appear untested by name. |
| normalization | 3 | Covers the default tick mapper, normalization service, and exchange timestamp normalizer — thin for 16 main files; the price/volume/OI unit-conversion classes appear untested by name. |
| rustsidecar | 2 | One unit test (`RustSidecarClientTest`) and one integration test (`RustSidecarLifecycleManagerIT`) for 8 main files — reasonable given the package's small size, though the mapping-sync service appears untested by name. |
| config | 1 | Only the service-API-token security filter is tested; the datasource/Kafka/Redis/async configuration classes have no dedicated test by name (typically acceptable for `@Configuration` classes, but worth noting). |
| common | 1 | Only `HighResolutionNanoClock` is tested; the widely-used `NormalizedTick`/`QuoteSnapshot`/`OrderBookDepth` records and time/number utilities have no dedicated unit test by name. |
| calendar | 0 | **No dedicated test files found** for a 27-file package that computes trading-day/session/expiry logic central to both live and historical correctness. |
| *(migration)* | 1 | `FlywayMigrationVersionUniquenessTest` — cross-cutting, not package-specific. |

**Overall pattern** `INFERRED` from the counts above: connectivity, historical, candle, recovery, and persistence have the most proportionate test coverage; `calendar` (0 tests), `common` (1 test for widely-shared records), `auth` (missing Kite's own service impl test), and the `quality`/`instrument`/`subscription` large subpackages (individual rule/selection-strategy classes largely untested by name) are the most notable thin spots. This is a file-name-based coverage assessment only — test *quality* (assertion depth, edge-case coverage) was not evaluated; see Section 9.

---

## 8. Documentation Inventory (`docs\`)

`VERIFIED_IN_SOURCE` (file listing + first 1-2 non-blank lines of each file read). 45 Markdown files total, cataloged only — **not re-audited or redone**, per instructions.

| File | One-line description |
|---|---|
| `ARCHITECTURE_GAP_ANALYSIS.md` | Findings derived from `CURRENT_ARCHITECTURE_AUDIT.md`, listing architecture gaps by file/location. |
| `CROSS_SERVICE_PLATFORM_GAP_ANALYSIS.md` | Consolidated gap analysis across S1+S2+S3. |
| `CURRENT_ARCHITECTURE_AUDIT.md` | Prior full architecture audit of `com.marketdata` (stated 434 files at time of writing, vs. 523 now — repo has grown since). |
| `DHAN_ENDPOINT_VALIDATION_REPORT.md` | Phase 2 documentation-only investigation of Dhan API endpoints. |
| `DHAN_HISTORICAL_API_COVERAGE.md` | Dhan historical/rolling-option API coverage investigation. |
| `EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` | Phase 2 feasibility analysis: exact-contract vs. rolling vs. chain-snapshot historical options data. |
| `historical-backfill.md` | Overview of the historical backfill subsystem and its reuse of Kite auth/instrument-master/TimescaleDB infra. |
| `HISTORICAL_ARCHITECTURE_DECISIONS.md` | Gap 4 deliverable: canonical contract identity reconciliation decisions. |
| `HISTORICAL_BACKFILL_FEASIBILITY.md` | Phase 2 Deliverable F: 5-year historical backfill feasibility estimate. |
| `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` | Historical database/schema design proposal. |
| `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` | Requirements matrix for the historical data platform. |
| `HISTORICAL_DATA_SAMPLE_VALIDATION.md` | Phase 2 Deliverable E: sample-data validation. |
| `HISTORICAL_DOCUMENTATION_RECONCILIATION.md` | Inventory of contradictions found across other `docs\*.md` files. |
| `HISTORICAL_IMPLEMENTATION_ROADMAP.md` | Phase 1 Deliverable F: historical-platform implementation roadmap. |
| `HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` | Phase 2 Deliverable D: microstructure data-provider analysis. |
| `HISTORICAL_PERFORMANCE_AND_SCALE_MODEL.md` | Gap 6: theoretical performance/scale model for historical ingestion. |
| `HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md` | Phase 2: historical-provider capability comparison matrix. |
| `HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md` | Phase 2: gaps in current historical-provider coverage and alternatives. |
| `HISTORICAL_REPOSITORY_AUDIT.md` | A prior repository audit scoped to historical functionality only. |
| `HISTORICAL_S2_S3_DATASET_CONTRACT.md` | Gap 5 (PROPOSED/RECOMMENDED, not implemented): S1→S2/S3 dataset manifest and readiness-event contract. |
| `HISTORICAL_STORAGE_AND_VOLUME_VALIDATION.md` | Phase 2 Deliverable G: storage/volume validation across 3 scenarios. |
| `HISTORICAL_TARGET_ARCHITECTURE.md` | Proposed target architecture for the historical data subsystem. |
| `PHASE_1_CLOSURE_REPORT.md` | Closure report for the Phase 1 historical-data-platform documentation remediation. |
| `PHASE_2_ARCHITECTURE_COMPATIBILITY_REPORT.md` | Phase 2: architecture-compatibility assessment. |
| `PHASE_2_CLOSURE_REPORT.md` | Final synthesis/closure report for Phase 2. |
| `PHASE_2_DECISION_REGISTER.md` | Phase 2: decision register synthesizing 10 prior investigations. |
| `S1_CONFIGURATION_REFERENCE.md` | Ground-truth configuration reference sourced from `ApplicationProperties`. |
| `S1_DATA_DICTIONARY.md` | Ground-truth data dictionary of canonical model fields. |
| `S1_FINAL_ACCEPTANCE_REPORT.md` | Final acceptance report responding to a "Final Engineering Mandate". |
| `S1_FINAL_ARCHITECTURE.md` | Ground-truth status description of the implemented architecture. |
| `S1_IMPLEMENTATION_STATUS.md` | Evidence-based status against a "Master Correction & Completion Mandate". |
| `S1_PHASE_0_4_AUDIT.md` | Independent completion audit for phases 0–4. |
| `S1_PHASE_0_BASELINE.md` | Phase 0: repository baseline / architecture freeze. |
| `S1_PHASE_1_MAPPING.md` | Phase 1: canonical instrument master + versioned provider mapping. |
| `S1_PHASE_2_KITE_LIVE_PIPELINE.md` | Phase 2: Kite WebSocket → Rust live pipeline (Kite-only scope). |
| `S1_PHASE_3_KAFKA_RELIABILITY.md` | Phase 3: Kafka production reliability/ordering/zero-silent-loss. |
| `S1_PHASE_4_PERSISTENCE.md` | Phase 4: Redis + TimescaleDB persistence. |
| `S1_PHASE_5_MULTI_BROKER.md` | Phase 5: Dhan + Angel One multi-broker implementation status. |
| `S1_PHASE_6_HISTORICAL_INGESTION.md` | Phase 6: historical ingestion and backfill status. |
| `S1_PHASE_7_DATA_LAKE.md` | Phase 7: Flink/Parquet/Iceberg/Garage data-lake status (states "COMPLETE"). |
| `S1_PROVIDER_CAPABILITY_MATRIX.md` | Provider capability matrix sourced from `ProviderCapabilityRegistry`. |
| `S1_RUST_DATA_PLANE.md` | Status of the Rust Kite decoder/data-plane (states decoder verified, sidecar integration not yet built — note: may be superseded by later phases given `rustsidecar` package now exists in full). |
| `S2_S3_DATA_AVAILABILITY_ASSESSMENT.md` | Assessment of data availability for downstream S2/S3 ML-forecasting needs. |
| `architecture\implementation-plan.md` | Original architecture gap-audit and delivery plan predating the phase docs above (states 16 packages / ~375 files at time of writing). |

---

## 9. File-by-File Coverage Ledger (Sampling Strategy & Honest Gaps)

**Sampling strategy actually used:**
1. **Full directory/file enumeration** (100% coverage) for: all `com.marketdata` packages (main + test), `rust\` (excluding `target\`), `flink-datalake\` (excluding `target\`), `docs\`, `db\migration\`, `docker\`, `infra\`. This gives complete, verified structural coverage — every file's existence and path is accounted for.
2. **Full content reads** of: `application.yml` (entire file), `pom.xml` (header/dependency section), `Dockerfile` (entire file), `rust\sidecar\src\protocol.rs` (entire file), `rust\Cargo.toml`, `flink-datalake\...\DataLakeArchiveJob.java` (entire file), `flink-datalake\...\HistoricalCandleIcebergSchema.java` (entire file), `RustSidecarClient.java` (entire file), and the Flyway migration headers (`CREATE TABLE`/`ALTER TABLE` statement grep across all 12 files, not full-body reads of every column).
3. **Targeted/partial reads** (via 4 parallel read-only explore sub-agents, one per package group) of representative architecturally-significant classes in each of the 17 `com.marketdata` packages — typically the primary service interface + its implementation, the primary repository, the primary controller, and 2-4 supporting classes per package. This was a deliberate sample, not exhaustive reading, chosen to fit this audit's time/scope: roughly **60-90 of the 523 main files** were actually opened and read (directly or via sub-agent), i.e., **~12-17% direct read coverage**, with the remaining ~83-88% of files known only by filename/path/package placement and inferred purpose from naming conventions and import relationships.
4. **Import-relationship (caller/consumer) analysis** was done via `grep`/import-statement scanning across the whole `src\main\java` tree per package, which is comprehensive for *compile-time* dependencies (confirmed cross-package `import com.marketdata.X` statements) but cannot detect event-driven (`@EventListener`) or reflection/Spring-proxy-based couplings that don't show up as direct imports — several such relationships (e.g., `normalization` → `persistence`) are flagged above as event-driven rather than import-based.

**Packages/files explicitly NOT read in depth, and why:**
- **`rust\sidecar\src\main.rs`** (32.7 KB) — only its module purpose was inferred from `protocol.rs` and cross-references; the actual dispatch loop, connection handling, and per-provider decoder routing logic inside `main.rs` were not read line-by-line. `BLOCKED` by time budget; `RECOMMENDED` follow-up if a deeper Rust-side audit is requested.
- **`connectivity\rust\RustFrameForwardingBridge.java`** (22.4 KB) — only partially inspected (via sub-agent import summary); full method-by-method logic not verified.
- The **`subscription\selection\`** subpackage (~20 of the 57 `subscription` files) — only the top 3-4 architecturally central classes (`AdaptiveSubscriptionSelectionEngine`, `AntiChurnSelectionManager`, `LiquidityRankingEngine`, etc.) were read; classes like `BudgetSelection`, `ContractDiscoveryResult`, `InMemoryMarketObservationProvider`, `MarketContextProvider`, `SelectionDecisionAuditService`, `StrikePolicy` were catalogued by name only.
- The **`instrument\canonical\`** subpackage (~25 of the 62 `instrument` files) — only `CanonicalInstrumentMappingServiceImpl` was read in depth; the various `Mapping*` value/status/result records and `JdbcProviderInstrumentMappingRepository` were not individually opened.
- Most **DTO/record/exception/enum classes** across every package (e.g., `*ResponseDto`, `*Exception`, `*Status`, `*Type` files) were catalogued by name/path only, not opened — these are typically low architectural-risk (simple data carriers) but this is an assumption, not a verified finding, for every single one of them.
- **All 92 test files' bodies** — test file *existence* and naming was fully enumerated (Section 7), but assertion logic, mock setups, and actual coverage depth were not read for any test file in this pass. The "well-tested vs. thin" assessment in Section 7 is based entirely on **test file count per package relative to main file count**, not on reading what each test actually asserts.
- **`README.md`, `HELP.md`, `SERVICE-1-IMPLEMENTATION-STATUS.md`** at repo root — not read in this pass (out of the explicit `docs\` scope requested, though arguably adjacent documentation).
- **`.env` / `.env.example`** — not read (likely contain only placeholder/secret-reference values, and reading them was not necessary for this structural inventory).
- **Flyway migration full SQL bodies** — only `CREATE TABLE`/`ALTER TABLE`/`CREATE INDEX` statement locations were grepped; full column-by-column schemas were not transcribed for every table (Section 5 lists representative/named columns only, not exhaustive DDL).
- **`flink-datalake` test files' bodies** and the `serde\`/`model\` classes beyond `ArchiveCandleRecord`/`DlqEvent` — catalogued by name only.
- **Rust `data-plane` crate internals** (`canonical.rs`, `dedup.rs`, `kafka_publisher.rs`, `mapping.rs`, `metrics.rs`, `pipeline.rs`, `spool.rs`, `validation.rs`) — only the `lib.rs` module list was read; individual implementation files were not opened.

**Net assessment:** This inventory provides **verified, complete structural coverage** (every file accounted for, every package's size and test-count known exactly) and **substantive, source-grounded narrative coverage** of the ~15-20 most architecturally important classes per package (roughly 60-90 of 523 main files read directly, plus full reads of all critical cross-cutting/protocol files: `application.yml`, the Flyway migration headers, the Rust↔Java protocol contract, and the Flink job's core class and Iceberg schema). It does **not** constitute a line-by-line read of the full 523-file main source tree, the full 92-file test tree, the full 25-file Rust source, or the full 14-file Flink module — a claim of 100% direct-read coverage would be false and is explicitly disclaimed here.

---

*End of inventory. No files outside `docs\service-1-audit\COMPLETE_REPOSITORY_INVENTORY.md` were modified to produce this document.*
