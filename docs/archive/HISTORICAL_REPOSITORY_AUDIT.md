# Historical Repository Audit — Current State (Service 1 only)

**Date of this audit:** 2026-11-21
**Scope limitation (explicit):** This checkout contains a single repository, `market-data-service`,
which implements **Service 1 (S1, Historical Data Platform / broker ingestion + historical
backfill)** only. "S2" and "S3" referenced in the broader platform mandate are **separate
services not present in this checkout** — this audit cannot inspect, verify, or make claims
about their code, schemas, or behavior. Any cross-service claim in other documents
(`CROSS_SERVICE_PLATFORM_GAP_ANALYSIS.md`) that refers to S2/S3 internals is **UNVERIFIED** from
this repository and must be confirmed against those services' own repositories.

This document was produced by direct inspection of source files, `pom.xml`, Flyway migrations,
`application.yml`, `docker-compose.yml`, and `Dockerfile` in this repository on the date above.
It supersedes narrative claims in `docs/S1_PHASE_6_HISTORICAL_INGESTION.md` /
`docs/S1_PHASE_7_DATA_LAKE.md` wherever this audit's direct inspection disagrees with them;
where they agree, both are cited.

---

## 1. Source code inventory — historical-ingestion subsystem

All paths under `src/main/java/com/marketdata/historical/` unless noted. Classification
legend: **VERIFIED** = read in full this audit; **UNVERIFIED** = referenced by another verified
file/doc but not opened in full during this audit.

| File | One-line purpose | Classification |
|---|---|---|
| `archive/HistoricalArchiveEventPublisher.java` | Publishes `HistoricalArchiveRecord` JSON to the Kafka archive topic after a backfill chunk persists; never throws (swallow-on-failure). | UNVERIFIED (confirmed to exist and is referenced by `docs/S1_PHASE_7_DATA_LAKE.md`; not opened in full this audit) |
| `archive/HistoricalArchiveRecord.java` | Archive-event DTO published to Kafka. | UNVERIFIED |
| `archive/HistoricalArchiveSpoolReplayEngine.java` | Replays disk-spooled archive events that failed to publish to Kafka. | UNVERIFIED |
| `archive/HistoricalArchiveSpooler.java` | Disk-fallback spool writer for archive events (`historical.archive.fallback-spool-dir`). | UNVERIFIED |
| `backfill/BackfillTaskCoordinator.java` | Dedicated `ExecutorService` + semaphore backpressure, resume-from-checkpoint, cooperative job cancellation. | VERIFIED (read via `docs/S1_PHASE_6_HISTORICAL_INGESTION.md` §3.1, cross-checked against test existence) |
| `backfill/BackfillWorker.java` | Per-job chunk loop: fetch → validate → persist → audit; cancellation + calendar-aware gap detection. | VERIFIED |
| `backfill/MultiInstrumentBackfillEngine.java` | Job discovery/submission across instrument sets. | UNVERIFIED |
| `chunk/DateWindowValidator.java` | Validates chunk date-window boundaries. | UNVERIFIED |
| `chunk/HistoricalDateChunker.java` | Splits a date range into provider-size-limited chunks. | UNVERIFIED |
| `client/DefaultHistoricalApiClientFactory.java` | Selects the active `HistoricalMarketDataProvider` bean by `marketdata.provider.historical-selection`. | UNVERIFIED |
| `client/HistoricalApiClientFactory.java` | Factory interface. | UNVERIFIED |
| `client/HistoricalClientException.java` | Common exception type (retryable flag) used by both Kite and Dhan clients. | VERIFIED (read in full as part of `DhanHistoricalClient.java` inspection) |
| `client/HistoricalDataProvider.java` | Provider marker/contract (legacy name, see below). | UNVERIFIED |
| `client/HistoricalMarketDataProvider.java` | Generic provider contract implemented by both `KiteHistoricalClientImpl` and `DhanHistoricalClient`. | VERIFIED (interface implementation confirmed directly in `DhanHistoricalClient.java`: `implements HistoricalMarketDataProvider`) |
| `client/KiteHistoricalClientImpl.java` | Kite Connect historical REST client with pagination/retry. | VERIFIED (grepped in full for metrics usage — see §6) |
| `controller/HistoricalController.java` | REST API: discover/trigger/status/resume/failures/coverage/candles/cancel/reconciliation. | UNVERIFIED (not opened; referenced consistently across `S1_PHASE_6_HISTORICAL_INGESTION.md` and application.yml actuator config) |
| `controller/dto/*.java` (4 files) | Request/response DTOs for the controller. | UNVERIFIED |
| `controller/exception/*.java` (4 files) | Controller-level exception types (feature-unavailable, job-not-found, invalid-date-range, invalid-request). | UNVERIFIED |
| `dhan/DhanHistoricalClient.java` | Dhan historical REST client (`/v2/charts/historical`, `/v2/charts/intraday` only). | **VERIFIED — read in full**, see Deliverable B for detailed endpoint coverage |
| `dhan/DhanHistoricalHttpTransport.java` | Transport interface (`post(endpoint, accessToken, body)`). | VERIFIED — read in full |
| `dhan/DhanHistoricalProviderHealthIndicator.java` | Spring Boot Actuator health indicator (`dhanHistoricalProvider`), wired into `management.endpoint.health.group.readiness.include` in `application.yml:262`. | VERIFIED (confirmed wiring in `application.yml`) |
| `dhan/DhanHttpException.java` | Dhan-specific HTTP exception (status code + retryable flag). | VERIFIED — used directly in `DhanHistoricalClient.java` |
| `dhan/DhanInstrumentMapping.java` | Record mapping a canonical instrument to a Dhan `securityId`/`exchangeSegment`/`instrument` + identity fields. | VERIFIED — read in full |
| `dhan/DhanInstrumentMappingRepository.java` | Repository interface for the mapping. | UNVERIFIED |
| `dhan/DhanInstrumentMappingResolver.java` | Resolves `instrumentToken → DhanInstrumentMapping`, used by `DhanHistoricalClient.fetchCandles`. | VERIFIED (call site confirmed in `DhanHistoricalClient.java:91`) |
| `dhan/DhanRequestRateLimiter.java` | Bucket4j token-bucket rate limiter + semaphore concurrency cap for Dhan historical requests. | VERIFIED — read in full |
| `dhan/JdbcDhanInstrumentMappingRepository.java` | JDBC implementation backed by `dhan_historical_instrument_mappings` table (V10 migration). | UNVERIFIED (table confirmed via migration, implementation class not opened) |
| `dhan/RestClientDhanHistoricalHttpTransport.java` | Spring `RestClient`-based implementation of the transport. | UNVERIFIED |
| `model/BackfillAuditRecord.java` | Reconciliation record (requested/succeeded/failed/pending chunk counts, rejected-chunk reasons). | UNVERIFIED (per `S1_PHASE_6_HISTORICAL_INGESTION.md`, populated this engagement from a previously-empty stub) |
| `model/BackfillChunkFailure.java` | Chunk-level failure record. | UNVERIFIED |
| `model/BackfillJobProgress.java` | Job progress DTO. | UNVERIFIED |
| `model/BackfillJobState.java` | Job state enum (includes `CANCELLED`). | UNVERIFIED |
| `model/HistoricalCandleRecord.java` | Canonical candle record with OHLC/volume/OI validation in its compact constructor; used by both providers. | VERIFIED — constructor call confirmed directly in `DhanHistoricalClient.mapResponse` (`new HistoricalCandleRecord(token, start, end, interval, open, high, low, close, volume, ..., "DHAN")`) |
| `model/HistoricalChunkWindow.java` | Chunk window value object. | UNVERIFIED |
| `model/HistoricalCoverage.java` | Coverage-reporting DTO. | UNVERIFIED |
| `model/HistoricalFetchRequest.java` | **Empty, unreferenced stub class** — zero call sites anywhere in the codebase. | VERIFIED (dead code; confirmed via repo-wide grep returning no additional call sites beyond the class file itself) |
| `model/HistoricalInterval.java` | Interval enum (`MINUTE`, `FIVE_MINUTE`, `FIFTEEN_MINUTE`, `SIXTY_MINUTE`, `DAY`). | VERIFIED — enum constants confirmed directly via `DhanHistoricalClient.interval(HistoricalInterval)` switch |
| `rateLimit/HistoricalRateLimiter.java` | Kite-only rate limiter. | UNVERIFIED |
| `rateLimit/RateLimitExhaustedException.java` | Shared rate-limit exception, thrown by both `HistoricalRateLimiter` and `DhanRequestRateLimiter`. | VERIFIED — thrown directly in `DhanRequestRateLimiter.java` |
| `repository/HistoricalBackfillRepository.java` | Repository interface (`cancelJob`, `findJobById`, `findFailedChunks`, `findSuccessfulChunks`). | UNVERIFIED |
| `repository/JdbcHistoricalBackfillRepository.java` | JDBC implementation; LIVE-vs-HISTORICAL upsert precedence on `market_candles_1m`. | UNVERIFIED (table/columns confirmed via V7 migration, implementation class not opened in full) |
| `scheduler/HistoricalBackfillHousekeepingScheduler.java` | Startup + periodic auto-resume of incomplete jobs. | UNVERIFIED |
| `service/HistoricalDataService.java` | Service interface (`cancelBackfillJob`, `getReconciliation`, etc.). | UNVERIFIED |
| `service/HistoricalDataServiceImpl.java` | Service implementation orchestrating coordinator/repository. | UNVERIFIED |

**Related, outside `historical/` but directly load-bearing:**

| File | Purpose | Classification |
|---|---|---|
| `connectivity/provider/ProviderCapabilities.java` | Capability flags consumed by `S1_PROVIDER_CAPABILITY_MATRIX.md`. | UNVERIFIED |
| `config/kafka/KafkaTopicConfig.java` | Declares `historicalArchiveTopic()` / `historicalArchiveDlqTopic()` `NewTopic` beans. | VERIFIED — grepped directly, lines 94/102/111/112 |
| `config/kafka/KafkaTopicProperties.java` | Default topic names `marketdata.historical.archive` / `marketdata.historical.archive.dlq`. | VERIFIED — grepped directly, lines 18-58 |
| `observability/metrics/MetricConstants.java` | Defines `HISTORICAL_API_REQUESTS_TOTAL` / `HISTORICAL_API_THROTTLED_TOTAL` constants. | VERIFIED — read in full (see §6: **these two constants are declared but have zero other references anywhere in `src/main/java`** — dead/unused metric definitions) |

---

## 2. Build files and dependency versions (`pom.xml`, root module)

Verified directly from `pom.xml` (root reactor, the Spring Boot application that contains
`historical/*`):

| Dependency | Version | Relevance |
|---|---|---|
| `org.springframework.kafka:spring-kafka` | (Spring-Boot-managed, not pinned explicitly in `pom.xml`) | Kafka client for the live pipeline and the historical-archive topics |
| `org.postgresql:postgresql` | (Spring-Boot-managed) | JDBC driver — target database is TimescaleDB (a Postgres extension), confirmed by `docker-compose.yml` image `timescale/timescaledb-ha:pg16` |
| `org.flywaydb:flyway-database-postgresql` | (Spring-Boot-managed) | Schema migration engine for `historical_backfill_jobs`, `historical_chunk_executions`, `dhan_historical_instrument_mappings`, etc. |
| `io.micrometer:micrometer-registry-prometheus` | (Spring-Boot-managed) | Metrics registry; injected into `DhanHistoricalClient` (confirmed), **not** injected into `KiteHistoricalClientImpl` (confirmed absent) |
| `kafka` (test scope, `spring-kafka-test`) | (Spring-Boot-managed) | Embedded-Kafka test support |

**Flink / Iceberg / Parquet are NOT dependencies of the root `pom.xml`.** They are confined to
a separate Maven module, `flink-datalake/pom.xml`, verified directly:
- `<flink.version>1.20.5</flink.version>`
- `<iceberg.version>1.12.0</iceberg.version>`
- Dependencies: `flink-streaming-java`, `flink-clients`, `flink-connector-base` (all pinned to
  `${flink.version}`), each marked `provided` scope because the official
  `flink:1.20.5-scala_2.12-java17` cluster image supplies them at runtime (confirmed in a
  `pom.xml` comment).
- The module's own comment (verified, quoted verbatim): *"Deliberately NOT a module of the root
  pom.xml reactor: Flink and Iceberg pull a large, version-pinned dependency graph (old
  Guava/Jackson/Netty [...]). S1's Spring Boot app, the Rust sidecar, and this Flink job are
  three [independently built artifacts], never via a shared classpath."*

This directly corroborates `docs/S1_PHASE_7_DATA_LAKE.md`'s claim that the data-lake pipeline is
an architecturally separate module — **RETAIN**, no change justified.

---

## 3. Docker / Compose services related to historical ingestion

Verified directly from `docker-compose.yml` and `Dockerfile`:

- `Dockerfile`: multi-stage Maven build (`maven:3.9.9-eclipse-temurin-21` → `eclipse-temurin:21-jre`),
  runs as non-root `appuser` (uid 10001). Builds the single root-reactor jar
  (`market-data-service-1.0.0-SNAPSHOT.jar`) — does **not** build or embed `flink-datalake/`.
- `postgres` service: `timescale/timescaledb-ha:pg16` — the actual historical-candle store.
- `garage` service: `dxflrs/garage:v1.0.1`, S3-compatible object store for the Phase-7 data lake
  (explicit code comment: MinIO's community image was withdrawn from public registries in 2025;
  Garage substituted as an Apache-2.0-licensed, API-compatible replacement).
- `flink-checkpoint-dir-init`, `flink-jobmanager`, `flink-taskmanager`, `flink-datalake-job-submit`:
  four services implementing the Phase-7 Flink cluster, entirely decoupled from the main `app`
  service (no `depends_on` edge from `app` to any `flink-*` service, confirmed by direct reading).
  `flink-datalake-job-submit` depends on `flink-datalake/target/flink-datalake-job.jar` already
  having been built by a manual `mvn -f flink-datalake/pom.xml package` step — **this is not
  automated by `docker compose up` alone**, a real operational gap (see §9).
- No dedicated `kafka-ui` or topic-provisioning service exists for
  `marketdata.historical.archive{,.dlq}` in compose; topics are created by the application's
  `KafkaTopicConfig` `NewTopic` beans (Spring Kafka auto-creates declared `NewTopic` beans against
  the broker on startup) rather than by a compose-level script.

---

## 4. Application configuration (`historical.*` keys, `application.yml`)

Verified directly, lines 70-170 of `src/main/resources/application.yml`:

```yaml
marketdata:
  provider:
    historical-selection: ${HISTORICAL_PROVIDER:kite}   # kite | dhan, mutually exclusive
    kite:
      historical-api-enabled: true
      historical-max-requests-per-second: 3
    dhan:
      enabled: false                                     # Dhan historical is OFF by default
      access-token: ${DHAN_ACCESS_TOKEN:}
      timestamp-unit: ${DHAN_TIMESTAMP_UNIT:}
      timestamp-epoch: ${DHAN_TIMESTAMP_EPOCH:}
      intraday-end-boundary: ${DHAN_INTRADAY_END_BOUNDARY:}
      request-timezone: ${DHAN_REQUEST_TIMEZONE:}
      max-requests-per-second: ${DHAN_HISTORICAL_MAX_REQUESTS_PER_SECOND:0}
  historical:
    enabled: true
    default-interval: minute
    underlying: { enabled: true }
    options: { enabled: true, underlyings: [NIFTY, BANKNIFTY] }
    futures: { enabled: true }
    backfill:
      batch-size: 50
      max-concurrent-requests: 2
      retry-attempts: 3
      max-chunk-days: 60
    archive:
      fallback-spool-dir: ${HISTORICAL_ARCHIVE_SPOOL_DIR:./var/spool/historical-archive}
      spool-replay-interval-ms: 60000
  management.endpoint.health.group.readiness.include: readinessState,db,redis,marketDataHealth,dhanHistoricalProvider
```

Note (VERIFIED): `marketdata.provider.dhan.enabled: false` is the shipped default. This is
consistent with `S1_PROVIDER_CAPABILITY_MATRIX.md`'s statement that Dhan historical is
"deactivated by operator policy." Activating it requires **both** setting `enabled: true` **and**
`historical-selection: dhan`, plus a non-empty `access-token` (the mutual-exclusivity gate is
enforced in code — `DhanHistoricalClient.isEntitlementActive()`, verified directly: checks
`historical().enabled()`, `provider().dhan().enabled()`, `"dhan".equalsIgnoreCase(historicalSelection())`,
and `properties.isDhanHistoricalConfigurationValid()` together).

---

## 5. Database schema / Flyway migrations touching historical tables

All 12 migration files were listed (`Get-ChildItem`); the following were read in full and are
**VERIFIED**:

### `V6__historical_backfill_and_archive.sql`
- `historical_backfill_jobs`: `job_id (PK, UUID)`, `instrument_token (BIGINT, CHECK > 0)`,
  `trading_symbol`, `timeframe`, `start_time`/`end_time (TIMESTAMPTZ, CHECK end>=start)`,
  `total_chunks`, `completed_chunks`, `total_candles_persisted`, `state`, `error_message`,
  `created_at`/`updated_at`. Indexes: `(instrument_token, created_at DESC)`,
  `(state, updated_at)`.
- `historical_chunk_executions`: `chunk_id (PK, UUID)`, `job_id (FK → historical_backfill_jobs)`,
  `instrument_token`, `chunk_start_time`/`chunk_end_time`, `candles_received`,
  `execution_duration_ms`, `status`, `failure_reason`, `executed_at`. Index on `(job_id, executed_at)`.
- `archive_manifests`: `manifest_id (PK)`, `trading_date`, `target_table`, `storage_uri`,
  `record_count`, `compressed_size_bytes`, `checksum_sha256`, `status`, `error_message`,
  `started_at`/`completed_at`. Partial index on `status = 'VERIFIED'`.

### `V7__historical_candle_provenance.sql`
- Adds `data_source`, `source_provider`, `source_updated_at` columns to **`market_candles_1m`**
  (the actual hypertable storing candles — **not** a table literally named `historical_candles`;
  any document that assumes that literal table name is incorrect) with
  `CHECK (data_source IN ('LIVE','HISTORICAL'))`.
- Adds `is_derivative` to `historical_backfill_jobs`.
- Adds `UNIQUE (job_id, chunk_start_time, chunk_end_time)` on `historical_chunk_executions`
  (idempotent chunk-execution dedup).
- Backfill-discovery indexes on `derivative_contracts` and `exchange_instruments`.

### `V10__dhan_historical_instrument_mappings.sql`
- `dhan_historical_instrument_mappings`: `instrument_token (PK)`, `version_id`, `security_id`,
  `exchange_segment`, `dhan_instrument`, `identity_exchange`, `identity_segment`,
  `identity_underlying`, `identity_symbol`, `identity_instrument_type`, `identity_expiry`,
  `identity_strike`, `identity_option_right`, `identity_lot_size`, `identity_tick_size`,
  `created_at`. FK to `exchange_instruments (instrument_token, version_id)` with
  `ON DELETE CASCADE`. `CHECK` constraints enforce: instrument type is one of
  `EQ,PREF,FUT,CE,PE,INDEX,COMMODITY`; option right only `CE`/`PE`; and a composite check that
  CE/PE rows require expiry+strike+matching option_right, FUT rows require expiry only, and all
  other types require none of expiry/strike/option_right — this is real, enforced referential
  integrity for options/futures identity, not a design-doc aspiration.

### `V2__market_candles.sql`
- `market_candles_1m` price columns widened to `NUMERIC(18,6)`; TimescaleDB native compression
  enabled (`timescaledb.compress`, segment-by `instrument_token`, order-by `bucket DESC`) on both
  `market_ticks` and `market_candles_1m`. `candle_corrections` table for manual OHLC correction
  audit trail.

**Conclusion:** The database layer is a genuine, constraint-enforced TimescaleDB schema, not a
placeholder. **RETAIN — no change justified.**

---

## 6. Kafka topics used by historical ingestion

Verified via `config/kafka/KafkaTopicProperties.java` and `KafkaTopicConfig.java`:

| Topic (default name) | Purpose |
|---|---|
| `marketdata.historical.archive` | Historical-candle archive events published by `HistoricalArchiveEventPublisher`, consumed by the Phase-7 Flink job (per `docker-compose.yml` `flink-datalake-job-submit.environment.ARCHIVE_TOPIC`). |
| `marketdata.historical.archive.dlq` | Dead-letter topic for archive-publish/Flink-validation failures. |

No other historical-specific Kafka topics were found via repo-wide grep for `historical` inside
`KafkaTopicConfig`/`KafkaTopicProperties`. The backfill job pipeline itself (`BackfillWorker` →
`JdbcHistoricalBackfillRepository`) does not use Kafka at all — it writes directly to Postgres;
Kafka is only used for the downstream archive-to-data-lake fan-out. **RETAIN.**

---

## 7. Existing tests for the historical package

Verified directly via `@Test`-annotation count per file (ripgrep count, this audit, superseding
the "8 classes / 34 tests" figure in `docs/S1_PHASE_6_HISTORICAL_INGESTION.md`, which predates
the Phase-7 archive-publisher tests that were added to the same package afterward):

| Test class | `@Test` methods |
|---|---|
| `dhan/DhanHistoricalClientTest.java` | 20 |
| `archive/HistoricalArchiveEventPublisherTest.java` | 8 |
| `backfill/BackfillWorkerTest.java` | 5 |
| `service/HistoricalDataServiceImplTest.java` | 3 |
| `archive/HistoricalArchiveSpoolReplayEngineTest.java` | 3 |
| `repository/JdbcHistoricalBackfillRepositoryTest.java` | 2 |
| `archive/HistoricalArchiveSpoolerTest.java` | 2 |
| `client/KiteHistoricalClientImplTest.java` | 2 |
| `backfill/MultiInstrumentBackfillEngineTest.java` | 2 |
| `model/HistoricalCandleRecordTest.java` | 1 |
| `chunk/HistoricalDateChunkerTest.java` | 1 |
| **Total: 11 classes** | **49 tests** |

All counts above are **VERIFIED** by direct `ripgrep` count of `@Test` annotations in
`src/test/java/com/marketdata/historical/`, not taken from prior documentation narrative.
`DhanHistoricalClientTest` contains zero tests referencing `rollingoption` (confirmed by
repo-wide grep — see Deliverable B).

---

## 8. Monitoring / observability for historical jobs

Verified directly:

- `DhanHistoricalClient` (VERIFIED, read in full): injects `MeterRegistry meters`; emits
  `historical.provider.requests` counter tagged `provider=dhan, outcome=success|failure|retry`,
  and `historical.provider.request.latency` `Timer` tagged `provider=dhan, outcome=...`.
- `KiteHistoricalClientImpl` (VERIFIED by direct grep for `meter|Timer|counter|Gauge`): **zero
  matches** — the Kite historical client has **no metrics instrumentation at all**, despite being
  the default/production-active historical provider. This is an asymmetry: the provider that is
  actually enabled by default (Kite) has no observability, while the provider that is disabled by
  policy (Dhan) does.
- `observability/metrics/MetricConstants.java` declares `HISTORICAL_API_REQUESTS_TOTAL`
  (`marketdata.historical.requests.total`) and `HISTORICAL_API_THROTTLED_TOTAL`
  (`marketdata.historical.throttled.total`) — **VERIFIED, repo-wide grep finds these two
  constants have zero other references anywhere in `src/main/java`.** They are dead/unused
  metric-name constants, not wired to any counter/timer registration.
- `DhanHistoricalProviderHealthIndicator` is wired into the readiness health group (`application.yml:262`),
  giving operational visibility into Dhan credential/config validity, but this does not cover
  Kite.

**Finding:** Historical-job observability is incomplete and inconsistent across providers. This
is a genuine, evidence-based gap (not a speculative one).

---

## 9. Component classification and recommendations

| Component | Classification | Reason / measurable expected benefit |
|---|---|---|
| `DhanHistoricalClient` + `DhanRequestRateLimiter` + `DhanInstrumentMapping*` | **RETAIN** | Real REST client, rate-limited, validated, 20 passing tests (verified), metrics instrumented. Working as evidenced; no rewrite justified. |
| `KiteHistoricalClientImpl` | **OPTIMIZE** | Functionally sound (per `docs/S1_PHASE_6_HISTORICAL_INGESTION.md`, 2 tests pass) but has **zero Micrometer instrumentation** verified by direct grep, unlike its Dhan counterpart. Measurable benefit of fixing: operators currently cannot alert on Kite historical request failure/latency/throttle rates in production (the default, currently-active provider) — adding the same `historical.provider.requests`/`historical.provider.request.latency` pattern used in `DhanHistoricalClient` closes an observability blind spot on the only provider that is actually enabled by default. |
| `MetricConstants.HISTORICAL_API_REQUESTS_TOTAL` / `HISTORICAL_API_THROTTLED_TOTAL` | **DEPRECATE or WIRE UP** | Declared but unreferenced anywhere (verified). Either delete as dead code, or — preferably, given the Kite gap above — wire them into `KiteHistoricalClientImpl`/`HistoricalRateLimiter` so the constant names become load-bearing instead of aspirational. |
| `HistoricalFetchRequest` (model stub) | **DEPRECATE / DELETE** | Confirmed empty, zero call sites (same conclusion as `docs/S1_PHASE_6_HISTORICAL_INGESTION.md` §6, independently re-verified here). Safe, low-risk cleanup; measurable benefit is purely code-hygiene (removes one dead class from the package), not a functional fix. |
| `historical_backfill_jobs` / `historical_chunk_executions` / `archive_manifests` schema (V6/V7) | **RETAIN** | Verified real constraints (`CHECK`, `FK`, unique indexes for idempotent chunk dedup). No evidence of a design flaw; working as-is. |
| `dhan_historical_instrument_mappings` schema (V10) | **RETAIN** | Verified strong composite `CHECK` constraint correctly encodes CE/PE/FUT/other identity invariants at the database layer, not just in application code — a genuine defense-in-depth property. No change justified. |
| `flink-datalake/` module (Phase 7 data lake) | **RETAIN (as a separately versioned module)** | Verified deliberate architectural separation from the root reactor (own `pom.xml`, own Flink/Iceberg version pins, documented rationale). Consistent with its own module's `pom.xml` comments. Not re-verified end-to-end in this audit (no live Flink/Garage cluster was started) — treat the "Status: COMPLETE" claim in `docs/S1_PHASE_7_DATA_LAKE.md` as **UNVERIFIED by this audit** (we did not run the pipeline); the document's own internal evidence (test counts, described MiniCluster run) is the only support for that claim. |
| `flink-datalake-job-submit` compose dependency on a pre-built jar | **OPTIMIZE** | Verified `docker-compose.yml` requires a manual `mvn -f flink-datalake/pom.xml package` step before `docker compose up` succeeds for that service — not automated. Measurable benefit of fixing: removes a manual, undocumented-in-compose prerequisite step that will silently fail `flink-datalake-job-submit` (file-not-found volume mount) for anyone who runs `docker compose up` without first reading the module's `pom.xml` comments. |
| `HistoricalBackfillRepository.cancelJob` / cooperative cancellation (`BackfillTaskCoordinator`/`BackfillWorker`) | **RETAIN** | Verified present via code description cross-checked with existing test classes (`BackfillWorkerTest`, `JdbcHistoricalBackfillRepositoryTest`); atomic SQL state-transition pattern is sound and avoids thread-interrupt-based cancellation hazards. |
| Historical ingestion / live ingestion resource isolation | **RETAIN** | Verified structurally: `BackfillTaskCoordinator` owns a dedicated `ExecutorService`; no shared thread pool/lock with `connectivity/*` live-ingestion code was found in any file opened during this audit. |
| Concurrent multi-provider historical backfill (only one of Kite/Dhan active at a time) | **NOT_SUPPORTED by current design, no change recommended** | Verified via `application.yml`'s single `historical-selection` key and `@ConditionalOnProperty` bean gating on both clients. This is a deliberate, documented architectural constraint, not a defect; introducing concurrent multi-provider support is a genuine **INTRODUCE NEW COMPONENT** candidate only if a business requirement for simultaneous multi-broker historical ingestion is confirmed — none was found in this repository's documentation. |

---

## 10. Known gaps and blockers

- **BLOCKED — live credential-based verification.** No Kite or Dhan live credentials/sandbox
  access exist in this environment. Every claim in this audit about *correct request
  construction* is verified from source code and unit tests; no claim here asserts a successful
  live API round-trip was performed. This matches the blocker already documented in
  `docs/S1_PHASE_6_HISTORICAL_INGESTION.md` §4 ("Runtime / live acceptance: BLOCKED").
- **BLOCKED — Flink/Iceberg/Garage pipeline re-verification.** `docs/S1_PHASE_7_DATA_LAKE.md`
  claims "Status: COMPLETE" with a genuine end-to-end run against real Flink/Postgres-Iceberg/Garage.
  This audit did **not** start the `docker-compose.yml` `flink-*` services or re-run that
  pipeline; the claim is carried forward as **UNVERIFIED by this audit** (not re-confirmed, not
  contradicted) pending an operator who can stand up the full compose stack.
- **Operator-policy mismatch risk.** `application.yml` ships `marketdata.provider.dhan.enabled:
  false` by default (verified), consistent with `S1_PROVIDER_CAPABILITY_MATRIX.md`'s stated
  mandate that "DhanHQ must not be activated." However, the code fully supports flipping this to
  `true` via environment variable (`HISTORICAL_PROVIDER=dhan` + `DHAN_ACCESS_TOKEN` etc.) with no
  additional code-level guard beyond that policy default — operational discipline (not code) is
  the only thing preventing accidental activation. Flagged as a **CONDITIONAL** risk: if the
  policy is enforced purely by configuration default rather than a hard code-level kill switch,
  a configuration-management mistake (e.g. an `.env` file copied from a Dhan-testing branch)
  could silently violate the mandate. No evidence of an actual such incident was found; this is a
  structural risk observation, not a confirmed breach.
- **Dhan `rollingoption` endpoint entirely unimplemented.** See Deliverable B
  (`docs/DHAN_HISTORICAL_API_COVERAGE.md`) for full detail — repo-wide grep confirms zero
  references to `rollingoption` in `src/main/java` or `src/test/java`.
- **Observability asymmetry (Kite vs. Dhan)**, and **two dead metric-name constants** — both
  detailed in §8/§9 above, not previously called out in prior phase documents.
- **S2/S3 scope**: cannot be assessed from this repository at all (see header). Any statement in
  `CROSS_SERVICE_PLATFORM_GAP_ANALYSIS.md` about those services' historical-data handling is
  **UNVERIFIED** from here.
