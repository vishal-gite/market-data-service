# S1 Market Data Service — Current Architecture Audit

Scope: `com.marketdata` (434 Java files), Java 21 / Spring Boot 3.3.2, Maven.
Only S1 exists in this workspace. S2 (analytics) and S3 (feature engineering) were not
available for audit and are out of scope for this document.

This is a factual, read-only audit. No code was changed. All file/line references were
verified against the source tree at
`c:\Users\vshls\Downloads\market-data-service\market-data-service`.

---

## 1. Package inventory

| Package | Responsibility | Representative classes |
|---|---|---|
| `connectivity` | WebSocket lifecycle, reconnect, heartbeat, health | `WebSocketConnectionManagerImpl`, `JavaNetKiteWebSocketClient`, `ReconnectManager`, `ConnectionHealthMonitorImpl` |
| `ingestion` | Frame→packet queueing and binary decode | `MarketDataIngestionServiceImpl`, `BoundedQueueIngestionBuffer`, `IngestionPipeline`/`IngestionWorker`, `KiteBinaryPacketDecoder` |
| `instrument` | Instrument master sync + in-memory resolution | `InstrumentMasterServiceImpl`, `InMemoryInstrumentResolver`, `KiteInstrumentProvider` |
| `normalization` | Raw packet → domain tick normalization | `MarketDataNormalizationServiceImpl`, `DefaultTickNormalizationMapper`, `SegmentPriceUnitConverter` |
| `quality` | Dedup, ordering, rule/anomaly validation, quarantine | `MarketDataQualityValidatorImpl`, `MemoryBoundedTickDeduplicator`, `PriceVelocityTracker`, `KafkaDlqQuarantineHandler` |
| `candle` | OHLC aggregation (1m/5m/15m), corrections | `InMemoryCandleAggregator`, `RollingCandleBuffer`, `MultiTimeFrameAggregator`, `CandleCorrectionEngine` |
| `publishing` | Kafka publication, circuit breaker, disk fallback | `KafkaTickEventPublisher`, `KafkaDurableEventPublisher`, `PublisherCircuitBreaker`, `FallbackDiskSpooler` |
| `persistence` | TimescaleDB batch writes, archiving | `AsyncTimescaleBatchWriter`, `TickBatchBuffer`, `JdbcTimescaleTickRepository`, `HypertableLifecycleScheduler` |
| `recovery` | Checkpoints, gap detection, replay, reconciliation | `CheckpointManagerImpl`, `GapDetectionService`, `SpoolReplayEngine`, `EodReconciliationService` |
| `subscription` | Adaptive instrument selection for live subscriptions | `AdaptiveSubscriptionSelectionEngine`, `SubscriptionLifecycleManager`, `SubscriptionReconciler` |
| `historical` | Backfill coordination, Kite/Dhan providers | `BackfillTaskCoordinator`, `BackfillWorker`, `HistoricalRateLimiter`, `DhanHistoricalClient` (dormant) |
| `auth` | Kite OAuth session lifecycle | `KiteAuthServiceImpl`, `KiteConnectAuthProvider`, `AuthSessionScheduler` |
| `calendar` | Exchange holiday/session calendar | provider/resolver/service classes |
| `observability` | Metrics, health, structured logging, custom tracing | `MarketDataMetricsFacade`, health indicators, `TraceContext` |
| `config` | Kafka/DB/Redis/security/websocket/scheduling config | `KafkaProducerConfig`, `KafkaTopicConfig`, `DataSourceConfig` |

**Trading/order-execution check:** a repo-wide search for `placeOrder`, `modifyOrder`,
`cancelOrder`, `gtt`, `basket` returned **no matches**. The service is read-only market
data + Kite OAuth session management only, consistent with the mandated integration
boundary.

**Dhan status:** `DhanHistoricalClient` exists and is fully implemented (HTTP client,
mapping, rate limiter, retries, metrics) but is only registered when
`marketdata.provider.historical-selection=dhan`. Default and `.env`-driven config select
`kite`, and `marketdata.provider.dhan.enabled=false`. Dhan is **present but dormant**, not
activated — consistent with the deferred-integration requirement.

---

## 2. End-to-end live data flow

```
Kite WebSocket (binary frames)
  → WebSocketFrameListener (fragment reassembly, 64 KB cap)
  → MarketDataIngestionServiceImpl (wrap in RawPacketEnvelope, non-blocking enqueue)
  → BoundedQueueIngestionBuffer (ArrayBlockingQueue, drop-when-full)
  → IngestionWorker (batch drain ≤256, KiteBinaryPacketDecoder.decode)
  → KiteMarketDataAdapter (publish RawQuotePacket as Spring ApplicationEvent)
  → NormalizationPipelineListener → MarketDataNormalizationServiceImpl
      (instrument resolution → DefaultTickNormalizationMapper → NormalizedTick)
  → MarketDataQualityValidatorImpl (identity, dedup, ordering, rules, anomaly, quarantine)
  → fan-out:
      a) InMemoryCandleAggregator.processTick (synchronous, in-process)
      b) MarketDataPublishingService.publishNormalizedTick (async Kafka, KafkaTickEventPublisher)
      c) Spring ApplicationEvent (enriched event, e.g. for persistence listener)
  → PersistenceEventListener → TickBatchBuffer → AsyncTimescaleBatchWriter → TimescaleDB
  → CandleWatermarkScheduler (cron, :01 each minute) finalizes 1m buckets
      → CandleIntegrityValidator → JdbcCandleRepository (batch upsert)
      → KafkaDurableEventPublisher (1m/5m/15m topics)
  → MultiTimeFrameAggregator rolls finalized 1m bars into 5m/15m bars
```

### Stage-by-stage detail

| Stage | Class | Threading | Data structure | Bound | Failure handling |
|---|---|---|---|---|---|
| Frame receipt | `WebSocketFrameListener` | JDK WebSocket callback thread | `ByteArrayOutputStream(4096)` | 64 KB message cap | reconnect triggered on error/close |
| Ingestion queue | `MarketDataIngestionServiceImpl` / `BoundedQueueIngestionBuffer` | non-blocking `offer` from callback thread | `ArrayBlockingQueue<RawPacketEnvelope>` | configured capacity (`ring-buffer-size: 65536`) | drop + counter (`RING_BUFFER_DROPPED`), no backpressure to socket |
| Decode | `IngestionWorker` + `KiteBinaryPacketDecoder` | `Executors.newFixedThreadPool(worker-threads: 4)` | batch `ArrayList` (≤256), per-tick `RawQuotePacket`/`RawMarketDepth`/depth-level allocations | packet count from 16-bit frame header; msg size bounded upstream | malformed subpacket caught and skipped per-packet |
| Normalization | `MarketDataNormalizationServiceImpl` | inline on event-listener thread (synchronous w.r.t. candle aggregation) | `BigDecimal` price conversions, immutable records per tick | n/a | instrument-not-found → handled by resolver contract |
| Quality/dedup | `MarketDataQualityValidatorImpl` | 1,024 striped locks, `ConcurrentHashMap<Long,AcceptedState>` | semaphore-bounded to 262,144 tracked instruments | rejects route to Kafka DLQ via `KafkaDlqQuarantineHandler` |
| Candle aggregation | `InMemoryCandleAggregator`/`RollingCandleBuffer` | synchronous, in event thread; `CandleWatermarkScheduler` finalizes via cron | `ConcurrentHashMap<CandleKey, MutableCandleBucket>`, unbounded eviction-on-success only | — | late ticks for closed buckets go to `LateTickHandler` |
| Publishing (ticks) | `KafkaTickEventPublisher` | async `KafkaTemplate.send` | — | circuit breaker (50 failures / 10s) | open circuit → drop, no app-level retry/DLQ for ticks |
| Publishing (candles) | `KafkaDurableEventPublisher` | async send | — | circuit breaker shared with ticks | failure → `FallbackDiskSpooler` (unbounded JSONL append) |
| Persistence | `AsyncTimescaleBatchWriter` | virtual-thread executor, 1000 ms flush | `TickBatchBuffer` (`ArrayBlockingQueue`, 65,536 capacity, 5 ms offer wait, bounded emergency deque) | DB failure → spool → emergency spool → fail-stop |
| Checkpoint | `CheckpointManagerImpl` | 10 s periodic flush + `@PreDestroy` | in-memory per-instrument map, `stream_checkpoints` table | not transactional with tick insert → up to 10 s of progress loss on crash |
| Recovery | `GapDetectionService`/`SpoolReplayEngine` | scheduled (60 s spool replay), outage ≥1 min triggers Kite historical backfill of the gap | — | failed gaps persisted as `FAILED`, require manual/later reprocessing |

---

## 3. Kafka topology (as configured in code, not yet verified against a live broker)

| Topic | Producer | Consumer in this repo | Key | Partitions / RF | Retention | Delivery guarantee |
|---|---|---|---|---|---|---|
| `marketdata.ticks.normalized` | `KafkaTickEventPublisher` | none found | instrument token (string) | 16 / 1 | 48 h | `acks=1`, no idempotence, `retries=3` — at-most-once-ish, reordering possible on retry |
| `marketdata.candles.1m` | `KafkaDurableEventPublisher` | none found | instrument token | 8 / 1 | 30 d | `acks=all`, idempotent producer, `max.in.flight=1`, `retries=MAX` — no transactions; not atomic with DB write |
| 5m / 15m candle topics | `KafkaDurableEventPublisher` | none found | instrument token | referenced via config property, **not visible in reviewed `application.yml`** — needs verification | — | same durable producer |
| `marketdata.quality.dlq` | **no producer found** in audited quality package (quarantine handler references a DLQ producer class not covered by this pass — verify `KafkaDlqQuarantineHandler` wiring) | none | — | 3 / 1 | 14 d | — |
| `marketdata.system.events` | **none** — `publishSystemEvent` only logs, does not actually publish | none | — | 3 / 1 | 7 d | dead code path |

Docker Compose's single Kafka broker defaults to 3 partitions / RF 1 broker-wide; the
application's explicit `NewTopic` beans override partition counts for the four declared
topics. **No consumers exist anywhere in this repository** — S1 is producer-only, which is
architecturally correct (S2/S3 are expected to consume), but it also means there is no
in-repo validation that consumer-side partitioning/ordering assumptions hold.

---

## 4. TimescaleDB schema (from Flyway migrations + bootstrap SQL)

- `market_ticks` — hypertable on `time`, PK `(time, instrument_token, tick_id)`,
  compression enabled (`segmentby=instrument_token`, `orderby=time DESC`), no explicit
  `chunk_time_interval` (Timescale default), no `add_compression_policy`/
  `add_retention_policy` — compression/retention run via application scheduler instead
  (`HypertableLifecycleScheduler`, daily at 17:00 IST; compress >2 days, drop >30 days
  gated behind verified archive + feature flag, default disabled).
- `market_candles_1m` — hypertable on `bucket`, PK `(bucket, instrument_token, timeframe)`,
  one supporting index `(instrument_token, bucket DESC)`, same compression pattern.
- `candle_corrections` — plain table recording old/new close + reason; **no evidence a
  correction event is republished to Kafka** — corrections are DB-only.
- `instrument_master_versions` / `exchange_instruments` — versioned instrument master with
  atomic activation.
- `stream_checkpoints`, gap/reconciliation tables (`V5__recovery_and_reconciliation.sql`).
- **Migration numbering defect — RESOLVED.** This section previously flagged two
  files both declaring version 8 (`V8__dhan_historical_instrument_mappings.sql`
  and `V8__adaptive_subscription_selection.sql`). Re-verified against the current
  repository (`deploy-config-defects` remediation pass): the Dhan mapping
  migration is now `V10__dhan_historical_instrument_mappings.sql`, and every
  migration version from V1 through V12 is unique (confirmed via a directory
  listing of `src/main/resources/db/migration/`). No duplicate version remains;
  no further action needed. This stale note is kept, corrected, rather than
  deleted, as a record that the defect was real and is now fixed.
- HikariCP: max pool 25, min idle 10, `reWriteBatchedInserts=true`, prepared statement
  caching enabled.

---

## 5. Observability inventory

- **Metrics:** Micrometer + Prometheus (`management.metrics.export.prometheus.enabled`).
  `MarketDataMetricsFacade` covers reconnects, ingested/dropped ticks, quality-drop
  reasons, pipeline-stage and end-to-end latency. Dhan path has its own request/latency
  counters even though dormant.
- **Health:** composite health indicators for clock drift, ingestion buffer, Kafka egress,
  WebSocket liveness, DB, Redis, Dhan readiness (readiness probe only, doesn't activate
  Dhan).
- **Tracing:** custom (`TraceContext`, `NumericTraceIdAllocator`, `KafkaTraceHeaders`) —
  **no OpenTelemetry SDK, no Jaeger/Zipkin exporter**. No queue-depth, executor-saturation,
  or DB-contention metrics were found.
- **Logging:** structured JSON via `logback-spring.xml`, MDC context, sensitive-data
  masking, rolling retention.

---

## 6. Resource/config summary relevant to performance

- `spring.threads.virtual.enabled: true` — virtual threads are on, but the ingestion
  worker pool (`IngestionPipeline`) uses `Executors.newFixedThreadPool` (platform threads),
  not virtual threads; `AsyncTimescaleBatchWriter` does use a virtual-thread executor.
- `marketdata.ingestion.worker-threads: 4`, `ring-buffer-size: 65536`.
- `marketdata.buffer.batch-flush-size: 1000`, `flush-interval: 1000ms`.
- `kite.max-websocket-connections: 1`, `max-tokens-per-connection: 3000` — single
  WebSocket connection is a structural throughput ceiling independent of app code.
- Historical backfill: 2 concurrent requests, 50-row batch, 60-day max chunk, Bucket4j
  rate limiter at `historical-max-requests-per-second: 3`.

This document is the factual baseline. See `ARCHITECTURE_GAP_ANALYSIS.md` for prioritized
findings, risk ratings, and recommendations derived from it.

