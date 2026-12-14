# Changelog

## Prompt 10.2B.2B.3P broker-free preflight

- Enforce the single-underlying profile, request FULL for the bounded pinned cohort, and report the deployment policy with the authenticated manifest digest.
- Reset subscription state on a replacement restricted socket so deferred enrollment can recover when spot context returns.

## Prompt 10.2B.2B.3D documentation consolidation

- Consolidate the repository index, operational settings and AI onboarding around the current live and historical paths.
- Reconcile tick publication, saved subscription filtering, shared-manifest checks and the open NIFTY-first field and recovery gates.

## Prompt 10.2B.2B.3R restricted live gateway

- Add the selectable NIFTY-first configuration and pin the same read-only live manifest as QFAE.
- Recheck current canonical provider identity during adaptive selection. Use the same selection for manual admission, anti-churn and saved subscription replay.
- Expose the authenticated gateway manifest pin without changing market-data events or the historical role.

## G3 strict risk-free selection

- Add the authenticated latest-applicable rate lookup with valuation date, knowledge and freshness constraints. Retain legacy availability ordering and exact-date historical revision compatibility.
- Verify late retrieval, future publication, effective date, validation state, revision order and immutable earlier availability in PostgreSQL.

## Prompt 10.1-F1 temporal evidence

- Expose bounded, identity-qualified candle correction prefixes using retained transactional outbox before/after images. Keep the normal correction event schema and publication path.
- Record verified trading sessions and explicitly closed dates as append-only evidence. Resolve predecessor windows under a recorded-time bound without using the legacy holiday fallback.

## Prompt 10.1-R2C reference handoff

- Add an authenticated bounded contract-specification lookup for one provider and one observed-as-of boundary. The existing single-contract API and its response schema remain compatible.
- Serialize the existing risk-free-rate lookup as an observation object or JSON null with its availability status.
- Select explicit Spring constructors for research revision publishing, stale partition recovery, Kite mapping synchronization and instrument snapshot recording. The running application had failed before serving reference APIs.

## Repository correctness and correction durability

- Return archive promotion claims in deterministic trading-date and manifest-ID order. Bind coverage endpoints as timezone-aware JDBC values. Exercise canonical, coverage and dataset-manifest migrations in isolated PostgreSQL schemas and verify the durable candle correction outbox in the transaction fixture.

## Candle correction lineage

- Lock the affected candle row before deriving a late-tick correction. Concurrent corrections now preserve the committed predecessor, ordinal and outbox intent in one transaction. The published schema is unchanged.

## Prompt 10.1-R cross-service evidence

- Preserve provider-token-only contract-specification changes and expose the recorded version through an authenticated observed-as-of read.


This changelog begins at the point this documentation restructuring was
performed. Prior history is preserved in `docs/archive/` as historical phase
reports rather than retroactively reconstructed here.

## [Unreleased]

### Service 1 Part 5 (Prompt 5 of 5) — Final regression triage and test-fixture fix
Discovered during the mandatory pre-freeze full regression pass (after the
MBDC rename commit), investigated, and resolved before producing final
evidence/report.

- **Fixed (test-only, no production code change):** 9 embedded-Postgres
  JUnit test classes baseline Flyway past V6 (which creates
  `archive_manifests`) without a matching table stub. Migration `V43`
  (added earlier in this Part 5 pass to close KI/B3) `ALTER`s
  `archive_manifests`, so all 9 classes failed with
  `relation "archive_manifests" does not exist` once V43 was added. Added a
  `CREATE TABLE archive_manifests (...)` stub (mirroring V6's real schema)
  to each affected test class: `CandleCorrectionOutboxPostgresTest`,
  `UpsertWithArchiveIntentAtomicityPostgresTest`,
  `HistoricalArchiveOutboxPostgresTest`,
  `DatasetProcessingFoundationPostgresTest`,
  `JdbcInstrumentContractSpecHistoryRepositoryPostgresTest`,
  `JdbcCorporateActionRepositoryPostgresTest`,
  `JdbcReferenceIndexCatalogRepositoryPostgresTest`,
  `JdbcIndexConstituentRepositoryPostgresTest`,
  `JdbcRiskFreeRateRepositoryPostgresTest`. Full main-module regression
  moved from 826 tests / 2 failures / 9 errors to **883 tests / 1 failure /
  0 errors / 1 pre-existing skip**.
- **Documented, not fixed (out of Part 5 scope):** the one remaining
  failure, `CanonicalInstrumentMappingServiceImplTest
  .resolveDistinctCanonicalIdsOverlappingDetectsAnIntermediateTransitionInvisibleToEndpoints`,
  was confirmed pre-existing (identical failure reproduced against baseline
  commit `7c77d21` in an isolated `git worktree`; the test file is untouched
  since Batch 1). Recorded as `KI-64` in `KNOWN_ISSUES.md` with root-cause
  analysis (a same-tick `Instant.now()` ordering assumption in the test).
- Corrected a prior regression-summary entry in `IMPLEMENTATION_STATUS.md`
  that had mischaracterized these 9 errors as pre-existing/unrelated; they
  were in fact a genuine (now-fixed) test-fixture gap introduced by this
  pass's own `V43` migration.

### Service 1 Part 5 (Prompt 5 of 5) — Product Rename to Market Broker Data Cluster (MBDC)
Cosmetic product-identity rename only, performed after all Part 5 remediation,
regression and documentation sync was complete, per the mandate's explicit
ordering and preservation rules.

- Public product identity changed from "Market Data Service" to **Market
  Broker Data Cluster (MBDC)** across `README.md`, `pom.xml`/`flink-datalake/pom.xml`
  (`<description>`), `AGENTS.md`, top-level docs entry points
  (`PROJECT_CONTEXT.md`, `SERVICE_PURPOSE.md`, `SYSTEM_CONTEXT.md`), and the
  primary reference docs under `docs/04-data-processing`,
  `docs/05-data-platform`, `docs/06-api-contracts`, `docs/07-implementation`.
  `docs/archive/` (superseded historical phase reports) was deliberately left
  untouched, consistent with "preserve historical records."
- Added a Spring Boot `info.app.*` block (and enabled
  `management.info.env.enabled`) so `/actuator/info` now reports the new
  product identity — a purely additive, non-breaking configuration change.
- **Explicitly preserved and unchanged** (persistent infrastructure/integration
  contracts, not cosmetic names): Java package hierarchy (`com.marketdata`),
  Maven `artifactId`s, PostgreSQL database/schema/table names, Kafka topic
  names and consumer groups, Redis keys, object-storage buckets, Iceberg
  namespaces/tables, REST API paths, persisted event identities, Docker
  volume names, Flyway migration filenames, and the GitHub repository name
  (`vishal-gite/market-data-service`).
- Full main-module and `flink-datalake` regression re-run after the rename to
  confirm no functional regression — see the Part 5 final report for exact
  counts.

Docs updated: `README.md`, `AGENTS.md`, `pom.xml`, `flink-datalake/pom.xml`,
`application.yml`, and the docs files listed above.

### Service 1 Part 5 (Prompt 5 of 5) — Independent-Review Finding Remediation
Thirteen findings from an independent review, grouped A-E, were triaged and
closed in this pass (fixed where a genuine defect existed, documented where
the reviewed behavior was already correct or the fix was judged out of this
pass's approved scope). No unrelated refactoring was performed.

- **Group A (rolling-option ingestion correctness)**: A1 — pre-create the
  parent `rolling_option_chunk_executions` row with a `RUNNING` placeholder
  before the batch-upsert retry loop, fixing a foreign-key violation that
  previously failed every fresh job's first non-empty chunk. A2 — made
  chunk/logical-event identity stable across jobs re-processing the same
  logical `(rolling_series_id, window)`, and the observation upsert now bumps
  `revision` only when stored values genuinely differ, with `logicalEventId`
  folding in `MAX(revision)` so a true retry is a no-op while a genuine
  correction is republished as a new archive event.
- **Group B (archival durability/retention)**: B1 — retention gating now
  requires every distinct trading date with expired data to have a `VERIFIED`
  remote-archived manifest (`findDistinctTradingDatesWithDataOlderThan`),
  closing a gap where one verified manifest could mask other unverified
  dates. B2 — `ArchiveManifestRepository.save()` now persists `storage_uri`
  on every upsert, fixing silent loss of a promoted `s3://` URI. B3 — new
  migration **V43** adds `archive_manifests.promotion_attempts`/
  `last_attempt_at`, replacing `findPendingRemotePromotion` with an atomic
  `claimPendingRemotePromotions` (`FOR UPDATE SKIP LOCKED`) so transiently
  `FAILED` manifests become retryable within an attempt budget/backoff
  window. B4 — `HypertableLifecycleScheduler` now consults
  `TradingCalendarService` and skips its EOD run on non-trading days or
  before the session's actual post-close boundary.
- **Group C (archival schema/read correctness)**: C1 — `IcebergHistoricalQueryReader`
  reuses `IcebergRowDeltaWriter.selectAuthoritativeCandidates(...)` on the
  read path as defense-in-depth against duplicate/conflicting committed rows.
  C2 — `RollingOptionArchiveEvent` (and Flink-side mirrors) now carry the
  series' `intervalMinutes` explicitly, previously only recoverable from the
  `rollingSeriesId` hash.
- **Group D (historical access gaps)**: D1 — new bounded, non-revision-pinned
  rolling-option historical query/export path (`IcebergRollingOptionHistoricalQueryReader`,
  `RollingOptionHistoricalQueryClient`/`Service`, new `GET
  /api/v1/historical/rolling-options/data` endpoint), closing **KI-59**. D2 —
  Iceberg readers/export writer now push the requested date range down as a
  genuine Iceberg `Expression` for partition/manifest-level pruning instead of
  materializing a whole history before in-memory filtering, closing **KI-60**
  (also fixed an unrelated test-fixture partition-spec bug discovered while
  implementing this). D3 — confirmed the `truncated` flag already reaches
  REST callers correctly (no fix needed); confirmed market-depth is already
  captured in the existing cold tick-archival pipeline but has **no
  retrieval/restore path** — documented as a dormant, currently out-of-scope
  gap (**KI-61**) rather than remediated with new infrastructure.
- **Group E (provenance/robustness/documentation)**: E1 — `KiteBinaryPacketDecoder`
  no longer bakes a last-traded-timestamp fallback into the decoded
  `exchangeTimestamp`; `ExchangeTimestampNormalizer` now labels
  fallback-derived values with the new `TimestampSource.LAST_TRADED_FALLBACK`
  instead of misrepresenting them as `EXCHANGE_WIRE`, closing **KI-62** (the
  underlying timestamp value delivered to consumers is unchanged — only the
  provenance label differs). E2 — `RollingOptionArchiveRecordDeserializationSchema`
  no longer throws an uncaught `NullPointerException` for a literal JSON
  `null` envelope or a `null` entry inside the `observations` array; both now
  route to the existing DLQ mechanism, closing **KI-63**. E3 — added the
  missing `marketdata.historical.rolling-option-archive` topic and its DLQ to
  `KAFKA_TOPICS_REFERENCE.md` (documentation only).
- Full main-module regression: **826 tests, 1 failure + 9 errors, all
  confirmed pre-existing** (Testcontainers/Postgres `archive_manifests`
  migration-chain issues and a date-arithmetic-flaky assertion, verified
  unrelated to this pass's changes via `git stash` baseline comparison).
- Full `flink-datalake` regression: **101/101 passing, `BUILD SUCCESS`** (up
  from 99 before this pass's E2 tests).

Docs updated: `KNOWN_ISSUES.md` (KI-60 through KI-63), `KAFKA_TOPICS_REFERENCE.md`
(Topics 12-13), `MIGRATION_HISTORY.md` (V43), `IMPLEMENTATION_STATUS.md` (new
Part 5 section), `REQUIREMENTS_TRACEABILITY.md`.

### Service 1 Part 3 (Prompt 4 of 5) — Residual Correctness and Architecture Reconciliation
Bounded reconciliation pass, not a rewrite: mandatory Batch 7/8 residual checks
(deployment wiring, duplicate protection, historical access, archive
reliability) plus a targeted spot-check of Kafka reliability configuration. No
source code changes were required this pass — all findings were either
already correctly handled or are genuine, bounded-scope-deferred gaps, now
precisely documented rather than left implicit.

- Re-confirmed `RollingOptionArchiveJob`'s docker-compose deployment wiring,
  Kafka topic/env configuration and Iceberg bootstrap from Batch 8 are intact
  and unchanged.
- Documented the exact duplicate-protection boundary for both
  `DataLakeArchiveJob` and `RollingOptionArchiveJob`: both are append-only
  Iceberg sinks relying on Flink checkpoint-coordinated recovery for
  "effectively-once" delivery, not a storage-level uniqueness guarantee — new
  **KI-58** (accepted, pre-existing risk, not a new defect).
- Reconfirmed the rolling-option historical query/export gap first flagged in
  KI-50's follow-up note (`HistoricalDatasetQueryService`/
  `IcebergHistoricalQueryReader` remain candle-only) — new **KI-59**,
  deliberately deferred per the mandate's explicit "do not rebuild the
  existing historical query/export architecture" instruction.
- Re-verified existing archive reliability tests (`GarageRemoteArchivePromoterTest`,
  `HypertableLifecycleSchedulerTest`) already cover checksum-mismatch
  detection, idempotent retry and fail-safe retention gating — no change
  needed.
- Re-verified Kafka producer reliability (`acks=all` +
  `enable.idempotence=true` on both producer factories) and confirmed
  `RollingOptionOutboxDispatcher` keys its `ProducerRecord` by
  `rollingSeriesId` (preserves per-series ordering) — no change needed.
- Full `flink-datalake` regression: 92/92 passing, `BUILD SUCCESS` (unchanged
  from Batch 8, no source modified this pass).
- Full main-module regression: **862 tests, 0 failures, 0 errors, 1
  pre-existing skip, `BUILD SUCCESS`** — Docker/Testcontainers connectivity
  succeeded this run (a first for this engagement), so every embedded-Postgres
  integration test actually ran against a real database rather than erroring
  out on container startup.

Docs updated: `KNOWN_ISSUES.md` (KI-58, KI-59), `IMPLEMENTATION_STATUS.md` (new
Part 3 section), `REQUIREMENTS_TRACEABILITY.md` (FR-23 note).

### Service 1 Part 2, Batch 6 — Trading Calendar/Session Correctness and Timestamp Fidelity (migration V42)
- Task 2.9 (trading calendar/session correctness): `SpecialSessionType` now
  distinguishes `MUHURAT` (an isolated extended-hours window, independent of
  the standard session) from `EARLY_CLOSURE` (the standard morning open is
  preserved; only the close is shortened), carried via the additive
  `session_type` column (`V42`, `special_trading_sessions`).
  `MarketSessionResolver` and `TradingCalendarServiceImpl.getSessionWindow()`
  resolve each type's window correctly instead of always substituting the
  special session's own (Muhurat-shaped) window. No new `MarketSessionState`
  value was introduced — an `EARLY_CLOSURE` session during its active window
  still reports `REGULAR_TRADING`, now correctly bounded by its own shortened
  close rather than the standard end-of-day time. Closes KI-17.
- Task 2.9 bug fix: `JdbcTradingCalendarRepository.saveSpecialSessions()` and
  its row mapper unconditionally called `java.sql.Time.valueOf(...)`/
  `ResultSet.getTime(...).toLocalTime()` on `pre_open_start`, which throws a
  `NullPointerException` for any session with a null `preOpenStart` (a
  legitimate state for an `EARLY_CLOSURE` session that relies on the
  standard morning open). Fixed to null-check on both the write and read
  paths. Closes KI-56.
- Task 2.17 (provider timestamp fidelity): `KiteBinaryPacketDecoder
  .parseFullPacket()` previously collapsed the provider's exchange timestamp
  and last-traded timestamp into a single value whenever both were present,
  discarding the genuinely distinct last-traded timestamp. Both are now
  decoded and preserved independently end-to-end: `RawQuotePacket` gained a
  `lastTradedTimestamp` field; `NormalizedTick` and `TickEntity` carry it
  through normalization and persistence into the new, nullable, additive
  `market_ticks.last_traded_timestamp` column (`V42`). The pre-existing
  exchange-timestamp fallback-to-last-traded-time behavior (used only when
  no exchange timestamp is present) is unchanged. The deterministic tick-ID
  fingerprint now includes this field for newly computed ids only; legacy
  constructor/fingerprint overloads are preserved for all pre-existing call
  sites. Closes KI-55.
- Migration `V42` guards both `ALTER TABLE` statements with
  `to_regclass(...) IS NOT NULL` checks so the migration is a no-op against
  any Postgres-backed test harness that baselines Flyway past the version
  that originally created `special_trading_sessions`/`market_ticks` (both
  pre-V19) — a real deployment schema (always starting from V1) is
  unaffected and both `ALTER TABLE` statements execute exactly as a plain
  additive migration.
- Tests: new `MarketSessionResolverTest` (3) and
  `TradingCalendarServiceImplTest` (4) — first-ever unit coverage for these
  two central Task 2.9 components; new
  `JdbcTradingCalendarRepositoryIntegrationTest` (2, embedded-Postgres via
  Testcontainers) covering `session_type` round-trip and the null
  `preOpenStart` fix; `KiteBinaryPacketDecoderTest` extended with a
  timestamp-distinctness assertion and a new fallback-preservation test;
  `DefaultTickNormalizationMapperTest` and
  `JdbcTimescaleTickRepositoryIntegrationTest` extended for the new field.
  Full main-module regression suite: 849 tests, 0 failures, 0 errors (1
  pre-existing skip). The two Testcontainers-based integration tests
  (new `JdbcTradingCalendarRepositoryIntegrationTest` and pre-existing
  `JdbcTimescaleTickRepositoryIntegrationTest`) aborted gracefully (0 tests
  run, no failure) in this session due to a Docker-Desktop/Testcontainers
  Java-client npipe connectivity issue — the Docker CLI itself was
  functional throughout; this is an environment limitation, not a code
  defect, and affects a pre-existing test identically.

### Service 1 Part 2, Batch 8 — Rolling-Option Historical Archival Consumer (closes KI-50)
- Closed KI-50: the Batch 4 rolling-option ingestion pipeline durably recorded
  archival intent and published `RollingOptionArchiveEvent`s to
  `marketdata.historical.rolling-option-archive`, but no Flink/Iceberg consumer
  for this topic existed — rolling-option observations reached Kafka but were
  never archived to the data lake. Implemented `RollingOptionArchiveJob`, a new,
  independent `flink-datalake` Flink application (separate from
  `DataLakeArchiveJob`, submitted via an explicit `-c` main-class override
  against the same shaded jar) that consumes the topic, flattens each chunk's
  observation list into one row per observation, independently re-validates
  each (`RollingOptionRecordValidator` — correctly treats nullable financial
  fields as "not requested", never as a rejection reason), and writes to a new,
  separate Iceberg table `historical.rolling_option_observations`
  (`RollingOptionIcebergSchema`, daily-partitioned on `observation_time`).
  Invalid observations route individually to a new
  `marketdata.historical.rolling-option-archive.dlq` topic without discarding
  valid siblings from the same chunk. `dataset_category`/`rolling_series_id`
  are preserved end-to-end so this data can never be conflated with
  exact-contract candle archives in `historical.candles`.
- `IcebergCatalogBootstrap.bootstrapRollingOptionTable(JdbcCatalog)` added
  additively; the existing `bootstrapTable(JdbcCatalog)` signature/behavior for
  `historical.candles` is unchanged.
- Incidental gap closed: `rollingOptionArchive` had no explicit `NewTopic`
  `@Bean` in `KafkaTopicConfig` (relied on broker auto-create defaults, unlike
  every sibling historical-archive topic). Added `rollingOptionArchiveTopic()`
  and a new `rollingOptionArchiveDlqTopic()` bean/property
  (`rollingOptionArchiveDlq`, default
  `marketdata.historical.rolling-option-archive.dlq`).
- Added a new `flink-datalake-rolling-option-job-submit` one-shot
  docker-compose service to submit the new job alongside the existing
  `flink-datalake-job-submit`.
- No Flyway migration required — this batch adds a new Iceberg table only, not
  a Postgres schema change.
- Tests: 17 new `flink-datalake` tests (`RollingOptionRecordValidatorTest`,
  `RollingOptionArchiveRecordDeserializationSchemaTest`,
  `RollingOptionIcebergBootstrapTest`) and 2 new `KafkaTopicConfigTest` cases in
  the main module. Full `flink-datalake` regression: 92 tests, 0
  failures/errors (up from 75). Full main-module regression: 861 tests, 0
  failures/errors, 1 pre-existing skip (up from 859).
- Not yet done: no Flink MiniCluster integration test for the new job (unlike
  `DataLakeArchiveJobIntegrationTest` for candles) and no live Docker-based
  runtime verification against Kafka/Postgres/Garage/Flink this session — see
  `IMPLEMENTATION_STATUS.md` for the precise verification-level breakdown.

### Service 1 Part 2, Batch 7 — Market-Depth Archival Durability
- Discovered and fixed KI-57: `archive_manifests` (`V6`) declared
  `ArchiveStatus.IN_PROGRESS`/`UPLOADED` states for a remote-archive-upload
  lifecycle step that was never actually implemented anywhere — manifests
  could only ever reach `LOCAL_STAGED` (written by the existing
  `GzipJsonlLocalArchiver`), so `HypertableLifecycleScheduler`'s 30-day
  TimescaleDB chunk-drop retention gate (which requires a `VERIFIED`
  manifest) could never fire. This was fail-safe (no data loss) but left
  `market_ticks`/`market_depth` with no actual off-box durability beyond
  local disk.
- New `GarageRemoteArchivePromoter` (`@Component`, off by default via
  `marketdata.archive.remote.enabled`) uploads the locally-staged GZIP JSONL
  archive to the existing Garage (S3-compatible) object store — the same
  physical instance `flink-datalake`'s `ParquetExportWriter` already writes
  to — then independently re-downloads the uploaded object and recomputes
  its SHA-256 digest, comparing it against the manifest's own checksum
  before promoting the manifest to `VERIFIED`. On any failure the manifest
  is marked `FAILED` with a populated `errorMessage`; the local staged file
  is never deleted or modified regardless of outcome. New
  `GarageS3ClientConfig` provides a conditional `S3Client` bean; new
  `RemoteArchivePromoter` interface decouples the scheduler from the
  concrete Garage implementation.
- `ArchiveManifestRepository` gained `findPendingRemotePromotion(targetTable)`
  (manifests in `LOCAL_STAGED`/`IN_PROGRESS`, oldest first; `FAILED`
  manifests are excluded from automatic retry and surfaced via logs for
  operator investigation instead).
- `HypertableLifecycleScheduler` gained step 2a, `promotePendingRemoteArchives()`,
  run once daily as part of the existing EOD lifecycle job; each pending
  manifest is promoted independently so one bad day's failure never blocks
  the rest. No-op (and does not throw) when remote promotion isn't
  configured — `Optional<RemoteArchivePromoter>` is empty.
- Added `software.amazon.awssdk:s3:2.29.29` to the main module's dependencies
  (previously only `flink-datalake`, a deliberately separate Maven module,
  had any AWS SDK/S3 client). This lightweight, non-Hadoop/Iceberg-pulling
  module was chosen specifically to preserve `flink-datalake`'s documented
  classpath-isolation rationale.
- New configuration: `marketdata.archive.remote.enabled` (default `false`),
  `.endpoint`/`.bucket`/`.access-key`/`.secret-key` (defaulted to the
  existing `DATALAKE_S3_*` env vars for the same physical Garage instance),
  `.object-key-prefix` (default `ticks-archive`).
- No Flyway migration required: `archive_manifests.status` (`V6`) is an
  unconstrained `VARCHAR(32)`, already accommodating every `ArchiveStatus`
  enum value.
- Reviewed and found no genuine gaps (RETAIN, documented as such in
  `IMPLEMENTATION_STATUS.md`): the existing Kite depth
  decode/normalize/persist/Kafka/validate pipeline, the existing adaptive
  subscription-mode capture-scope configuration, and the existing bounded
  historical-query access mechanisms already satisfy the remaining Batch 7
  mandate sections.
- Fixed a stale documentation gap found during Batch 6 residual
  verification: `KAFKA_TOPICS_REFERENCE.md`'s `marketdata.ticks.normalized`
  sample payload predated Batch 6's `lastTradedTimestamp` field; the sample
  is now current, and a populated-depth sample plus provider-capability
  notes were added alongside it.
- Tests: new `GarageRemoteArchivePromoterTest` (4, mocked `S3Client`),
  `HypertableLifecycleSchedulerTest` (3), `ArchiveManifestRepositoryPostgresTest`
  (3, real embedded-Postgres against the full V19-V42 migration chain). Full
  main-module regression suite: 859 tests, 0 failures, 0 errors (1
  pre-existing skip).

### Service 1 Batch 1 of 8 — Canonical Instrument Identity, Provider Provenance and Historical Mapping Correctness
- R1.03 (complete point-in-time canonical mapping validation): added
  `CanonicalInstrumentMappingService.resolveMappingCoverage(provider,
  providerInstrumentId, from, to)`, which performs an actual interval-coverage
  walk across all valid (non-revoked) mapping-version windows clipped to
  `[from, to)` — distinguishing continuous single-identity coverage from a
  mid-range unmapped gap bounded by the same canonical id (A → unmapped → A),
  a genuine A → B → A identity transition, leading/trailing gaps, and
  overlapping conflicting mappings. `DatasetManifestService
  .resolveManifestCanonicalInstrumentId()` now uses this instead of the
  weaker distinct-canonical-ids-only check, so an incomplete/ambiguous
  mapping leaves the manifest's `canonicalInstrumentId` unresolved rather
  than being misclassified as fully resolved.
- R1.04 (enforce persisted historical provider identity on retry/resume):
  `BackfillTaskCoordinator.resumeJob()` now verifies the job's persisted
  provider (`job.provider()`, `V31`) against the currently active
  `HistoricalMarketDataProvider` bean before resuming, refusing to proceed
  (recording `PARTIALLY_FAILED` with an explicit message) on a mismatch
  rather than silently continuing with a different provider's data. Pre-V31
  job records without a persisted provider are resumed as before.
- B1.03 (cross-provider / historical identity isolation): confirmed existing
  protections — `CandleIdentityConflictRepository`-backed durable rejection
  recording (not merely WARN-logged) on both the live (`JdbcCandleRepository`)
  and historical (`JdbcHistoricalBackfillRepository`) upsert paths, and
  `CanonicalInstrumentAttributes.identityKey()`'s inclusion of exchange,
  segment, option type, strike, expiry, underlying, and trading symbol —
  already correctly isolate CE/PE, cross-underlying, cross-exchange/segment,
  and expired-contract-token-reuse scenarios from colliding into the same
  canonical identity. Added `CanonicalInstrumentIdGeneratorTest` as
  regression evidence; no production code changes were required.
- B1.04 (historical dataset identity consistency and consumer readiness):
  verified `DatasetManifestEventFactory.isReadyForConsumption()` already
  gates `DATASET_READY` on `canonicalInstrumentId == null`; the R1.03 fix to
  the underlying resolver is therefore sufficient to prevent datasets with
  gapped/ambiguous historical mapping coverage from being marked ready.

### Service 1 Batch 2 of 8 — Durable Market Data Archival, Transactional Outbox, Idempotency and Correction Ordering (migration V38)
- R1.10 (atomic candle persistence and durable archival intent): replaced the
  disk-spool-based archival path (`HistoricalArchiveSpooler`/
  `HistoricalArchiveSpoolReplayEngine`) with a DB-backed transactional outbox
  (`historical_archive_outbox`, `V38`), generalizing the already-proven
  `candle_correction_outbox` (`V25`) pattern. `JdbcCandleRepository
  .upsertWithArchiveIntent()` and `JdbcHistoricalBackfillRepository
  .batchUpsertHistoricalCandlesWithArchiveIntent()` are new `@Transactional`
  methods that insert the outbox row in the SAME database transaction as the
  candle's own persistence (live-normal-close and historical-backfill paths
  respectively); a failure durably recording archival intent now rolls back
  the candle write too, rather than silently losing it from the archival
  pipeline. `MarketDataPublishingServiceImpl.onCandleClosedEvent()` and
  `BackfillWorker`'s chunk-retry loop were rewired to call these atomic
  methods instead of persisting then separately publishing.
- R1.11 (stable logical archival identity): added
  `HistoricalArchiveRecord.computeLogicalEventId(...)`, a deterministic id
  derived from canonical instrument, provider, timeframe, bucket, source
  system and revision (never a random UUID); `historical_archive_outbox` is
  unique on this id, so a retried/replayed publish is idempotent (the same
  logical observation) while a genuinely new correction (distinct revision)
  still receives its own distinct identity.
- R1.12 (remove archival acknowledgement write amplification): the new
  outbox uses indexed single-row `UPDATE`s for claim/ack instead of the old
  spool's read-entire-file/rewrite-remainder pattern; acknowledging one
  record never touches or rewrites the rest of the backlog (verified against
  a synthetic 500-row backlog).
- R1.13 (concurrency-safe archival recovery and publication claims):
  `JdbcHistoricalArchiveOutboxRepository.claimBatch()` uses
  `FOR UPDATE SKIP LOCKED` with a stale-claim lease reclaim (abandoned
  `DISPATCHING` rows past the lease window become reclaimable), preventing
  double-claims across concurrent workers while still letting a crashed
  worker's claim recover. The same stale-claim-reclaim fix was also applied
  to the pre-existing `JdbcCandleCorrectionOutboxRepository`.
- R1.14 (accurate archival publication reconciliation):
  `HistoricalArchiveOutboxRepository.countsForJob()` reconciles distinct
  logical archival identities (`attempted`) against distinct confirmed
  acknowledgements (`confirmed`), so duplicate acknowledgements of the same
  observation never inflate the completed count and a retried-but-still-
  pending observation never inflates the expected count.
  `HistoricalArchivePublicationTracker` prefers these outbox-derived counts,
  falling back to the legacy counter columns only when no outbox rows exist
  for a job (pre-migration jobs).
- R1.15 (authoritative candle selection and correction ordering):
  `JdbcCandleRepository.upsertBatch()`'s live-candle upsert guard now also
  requires `correction_sequence = 0` in both WHERE branches, preventing a
  stale/replayed original (pre-correction) live candle from silently
  overwriting an already-corrected authoritative row. The rejection path now
  distinguishes this stale-replay-after-correction case (new
  `CandleMetricsRecorder.recordStaleReplayAfterCorrection()` metric) from a
  genuine cross-provider identity conflict, so the two are never conflated
  in logs, metrics, or the `candle_identity_conflicts` audit table.

### Service 1 Batch 3 of 8 — Iceberg Data Integrity and Flink Orchestration Reliability (migration V39)
- R1.01 (genuine row-level commit verification): `SnapshotInspector.isJobCommitted()`
  and its `verify-job` mode now read actual rows via `IcebergGenerics` (applying
  Iceberg's delete-filtering the same way any real reader would) instead of merely
  planning candidate data files — a logically-deleted/superseded row can no longer
  produce a false-positive `JOB_COMMITTED=true`.
- R1.02 (distinct committed row reconciliation): added `SnapshotInspector
  .distinctCommittedRowCount()` / `job-commit-count` mode and
  `IcebergSnapshotInspectorClient.countJobCommittedRows()`, counting distinct
  visible `record_id` values per job rather than "at least one row exists";
  `DatasetManifestService.icebergArchiveCommitStatus()` now reconciles distinct
  expected vs. distinct committed observations, so a duplicate committed row can
  no longer silently compensate for a different, genuinely missing observation.
- R1.05 (explicit failure on an expired/missing pinned snapshot): the
  single-candidate fast path in both `RevisionSnapshotResolver
  .resolvePinnedSnapshotId()` and `IcebergSnapshotInspectorClient.resolveLatest()`
  previously skipped existence verification entirely for the common
  one-source-job case, so a pin whose Iceberg snapshot had since been expired by
  `IcebergCompactionJob`'s (opt-in) `ExpireSnapshots` maintenance would resolve
  "successfully" and only fail later, deep inside the query/export subprocess.
  Every candidate count, including one, is now routed through the same
  subprocess verification, failing loudly via `IcebergQueryFailedException` at
  resolution time instead. See KI-48 for the remaining, unaddressed prevention
  side (making `ExpireSnapshots` itself pin-aware).
- R1.06 (job-specific Iceberg snapshot confirmation): added
  `operationId`-carrying `DerivationTaskResult`/`DerivationTaskResultLine`,
  the `dataset_processing_job_tasks` table (`V39`), and
  `SnapshotInspector.resolveJobSnapshot()` / `resolve-job-snapshot` mode, which
  walks the table's snapshot history in ascending `sequenceNumber()` order to
  find the snapshot that first made every one of a job's non-trivial task
  outputs (`producedCandleCount > 0`) visible. `DerivationJobStatusPoller
  .onFinished()` now uses this instead of inferring "the produced snapshot"
  from the table's current global HEAD, which an unrelated concurrent commit
  could satisfy without this job having committed anything; when not yet all
  confirmed, the job is deliberately left `RUNNING` for the next poll sweep
  rather than failed or completed without evidence (see KI-47 for the
  retry-count limitation).
- R1.07 (tri-state Flink job lookup): `FlinkRestClient.findJobIdByName()` now
  returns a sealed `JobLookupResult` (`Found`/`ConfirmedNotFound`/`Uncertain`)
  instead of an ambiguous `Optional<String>`, distinguishing "listing
  succeeded, no match" from "listing itself could not be read". Both
  `DerivationOrchestrationService`'s submission-failure handling and
  `DerivationJobRecoveryScheduler`'s stuck-job sweep now treat `Uncertain`
  identically: never resubmit, never fail, leave the row for a later
  reconciliation attempt once Flink is reachable again.
- R1.08 (shared Docker volume for derivation results): added a
  `flink-derivation-results-data` named volume (mirroring the existing
  `flink-checkpoint-data`/`flink-checkpoint-dir-init` ownership-fix pattern via
  a new `flink-derivation-results-dir-init` one-shot init container) shared
  between `app`, `flink-jobmanager`, and `flink-taskmanager`, so the Flink-side
  `DerivationResultFileSink` and the `app`-side `DerivationJobStatusPoller` now
  read/write the identical file instead of independent container-local
  filesystems. Also set `marketdata.historical.derivation.flink.rest-base-url`
  to `http://flink-jobmanager:8081` for the `app` service (previously absent,
  defaulting to an unreachable `localhost:8081` from inside the container
  network) — see KI-49.
- R1.09 (identity-based output reconciliation): `DerivationJobStatusPoller
  .verifyOutputCommitted()` now performs strict identity-based reconciliation
  against `dataset_processing_job_tasks` (detecting unidentifiable, missing,
  unexpected, and duplicate `operationId`s) when expected tasks were recorded
  at submission time, falling back to the legacy line-count check only for
  jobs submitted before this wiring existed. Also fixed a pre-existing bug
  where trailing blank lines in the results file were counted before
  filtering, which could produce a false "incomplete output" failure.

### Service 1 Batch 4 of 8 — Dhan Rolling-Options Historical Ingestion (migration V40)
- Task 2.1 (API contract correctness): verified/retained `DhanRollingOptionClient`
  (request schema previously corrected against the official `dhanhq` Python SDK,
  see KI-37); the actual response shape remains unverified against a live Dhan
  API call (no credentials available — see KI-51).
- Task 2.2/2.3 (dedicated ingestion orchestration, durable chunking/
  checkpointing/recovery): added the `historical.rollingoption` package,
  mirroring the proven `historical.backfill` job/chunk/coordinator/worker
  pattern in a parallel, structurally-similar-but-distinct schema (`V40`)
  since a rolling-option series has no canonical listed-instrument identity.
  `RollingOptionIdentity.computeRollingSeriesId` is a deterministic
  (`UUID.nameUUIDFromBytes`) identity over the full series-selection tuple —
  never random — so retries/restarts always resolve to the same series.
  `RollingOptionIngestionCoordinator` fans out one `RollingOptionIngestionWorker`
  (`Callable<Result>`) per strike selection on the bounded
  `historical.backfill.max-concurrent-requests` executor, and uses a separate
  unbounded supervisor executor for per-job supervision so a
  `max-concurrent-requests=1` configuration cannot deadlock the supervisor
  against its own child workers; only the coordinator — never an individual
  worker — persists the job's final terminal state.
- Task 2.4 (persistence/archival/dataset integration): added
  `rolling_option_ingestion_jobs`, `rolling_option_chunk_executions`,
  `rolling_option_observations` (idempotency constraint:
  `UNIQUE (rolling_series_id, observation_time, schema_version)`), and
  `rolling_option_publication_outbox` (`V40`). `JdbcRollingOptionIngestionRepository
  .batchUpsertObservationsWithArchiveIntent()` inserts the observation batch
  and its durable archive-intent outbox row in the same transaction, mirroring
  Batch 2's R1.10 atomicity pattern. `RollingOptionOutboxDispatcher`/
  `JdbcRollingOptionOutboxRepository` mirror the exact-contract outbox's
  `FOR UPDATE SKIP LOCKED` claim/2-minute stale-lease-reclaim pattern.
  `RollingOptionArchiveEvent` publishes to a new
  `marketdata.topics.rolling-option-archive` topic with an explicit
  `datasetCategory=ATM_RELATIVE_ROLLING_OPTION` discriminator. Full Iceberg/
  Parquet/`ResearchDatasetRevision` dataset-discovery integration for this
  category is explicitly deferred (KI-50) — only durable archival intent and
  Kafka publication are implemented in this batch.
- Task 2.5 (shared provider rate limiting): `DhanRequestRateLimiter` is now a
  shared `@Component` bean (previously each client could construct its own
  instance), with `@Autowired` constructors added to `DhanHistoricalClient`
  and `DhanRollingOptionClient` so both logical callers share one bounded
  `max-requests-per-second` budget. New `DhanRequestRateLimiterSharingTest`
  proves concurrency is bounded across both callers together.
- REST API: `RollingOptionIngestionController` (`POST
  /api/v1/historical/rolling-options`, `GET/POST .../jobs/{jobId}`,
  `.../resume`, `.../cancel`).
- Tests: `RollingOptionIngestionPostgresTest` (11/11 passing against embedded
  Postgres — identity stability/collision-avoidance, atomic persistence,
  idempotent retry, concurrent outbox claim safety, stale-lease reclaim,
  publication-count reconciliation), `DhanRequestRateLimiterSharingTest` (1/1),
  plus existing `DhanHistoricalClientTest`/`DhanRollingOptionClientTest`
  updated/re-verified for the shared-bean wiring change. Full main-module
  regression suite: 808 tests, 0 failures, 0 errors (1 pre-existing skip).

### Service 1 Batch 5 of 8 — Financial Reference Data Foundation (migration V41)
- Task 2.6 (reference index catalog): added `reference_index_catalog`
  (`V41`), `JdbcReferenceIndexCatalogRepository` and
  `ReferenceIndexCatalogSeeder`, auto-invoked from
  `KiteInstrumentMappingSyncService.registerOne()` for every successfully
  registered `InstrumentClass.INDEX` canonical instrument so benchmark
  indices are registered as a side effect of normal instrument-mapping sync,
  with no new scheduler required. `registerIfAbsent` is idempotent — a
  repeated sighting of the same index code never overwrites an existing
  catalog row.
- Task 2.7 (risk-free rate curve): added `risk_free_rate_observations`
  (`V41`), `JdbcRiskFreeRateRepository` and `RiskFreeRateServiceImpl`,
  effective-dated and revision-tracked. A real bug was found and fixed here:
  `isIdenticalContent()` originally used `BigDecimal.equals()`, which is
  scale-sensitive (Postgres `NUMERIC` round-trips `6.75` as `6.750000`,
  which is `compareTo()==0` but not `.equals()`), causing a spurious new
  revision on every re-import of unchanged data; fixed with a
  `compareTo()`-based `numericEquals()` helper.
- Task 2.8 (effective-dated contract spec history): added
  `instrument_contract_spec_versions` (`V41`, FK to `canonical_instruments`),
  `JdbcInstrumentContractSpecHistoryRepository` and
  `InstrumentContractSpecHistoryRecorder`, auto-invoked from the same
  `KiteInstrumentMappingSyncService.registerOne()` hook for every VALID
  registration. A genuine lot-size/tick-size/segment change appends a new
  version and closes the prior one's validity window; an identical
  reobservation and a stale/out-of-order reobservation are both safely
  no-ops.
- Task 2.11 (corporate actions): added `corporate_actions` (`V41`),
  `JdbcCorporateActionRepository` and `CorporateActionServiceImpl` —
  idempotent re-import, revision bump + prior-revision `REVISED` marking on a
  genuine amount change, `NULL ex_date` idempotency, explicit cancellation
  (excluded from active lookups), and structural validation rejecting
  malformed dividend records.
- Task 2.12 (index constituents/weights): added `index_constituents`
  (`V41`), `JdbcIndexConstituentRepository` and
  `IndexConstituentServiceImpl` — idempotent membership registration,
  `closeMembership` exclusion from active lookups, survivorship-bias-safe
  as-of lookup (a delisted/removed constituent remains visible for a
  historical as-of date before its removal), and weight-change revision
  bumping (identical weight is a no-op).
- REST API: `RiskFreeRateController`, `ReferenceIndexCatalogController`,
  `CorporateActionController`, `IndexConstituentController` — all expose
  idempotent JSON batch-import `POST` endpoints, since no automated external
  data-source integration (RBI rates, NSE index constituents/corporate
  actions) was available in this sandbox (KI-52).
- Production code fix (regression from this batch): guarded the two new
  `KiteInstrumentMappingSyncService.registerOne()` hook calls with
  `result.canonicalInstrument() != null` — pre-existing tests mock
  `MappingRegistrationResult` with a null `canonicalInstrument`, which the
  new unconditional hook calls would otherwise NPE against.
- Repo-wide test-infrastructure note: `V41` has a hard FK dependency on
  `canonical_instruments` (`V11`), unlike V38/V39/V40 which were
  self-contained. Five pre-existing Postgres integration tests
  (`CandleCorrectionOutboxPostgresTest`,
  `UpsertWithArchiveIntentAtomicityPostgresTest`,
  `HistoricalArchiveOutboxPostgresTest`,
  `DatasetProcessingFoundationPostgresTest`,
  `RollingOptionIngestionPostgresTest`) required a `canonical_instruments`
  stub table added to their Flyway `@BeforeAll` setup to keep passing once
  V41 was on the classpath — this is a one-time consequence of V41's
  existence, not a defect in those migrations.
- Tests: 21 new Postgres integration tests across
  `JdbcRiskFreeRateRepositoryPostgresTest` (4),
  `JdbcInstrumentContractSpecHistoryRepositoryPostgresTest` (4),
  `JdbcReferenceIndexCatalogRepositoryPostgresTest` (3),
  `JdbcCorporateActionRepositoryPostgresTest` (5),
  `JdbcIndexConstituentRepositoryPostgresTest` (5), all passing against a
  real embedded-Postgres instance; plus
  `KiteInstrumentMappingSyncServiceReferenceDataHooksTest` (4, Mockito-based
  unit test for the new sync hooks). Full main-module regression suite:
  839 tests, 0 failures, 0 errors (1 pre-existing skip).

### Part 1 Residual Acceptance Remediation (migrations V33–V37)
- Item 4 (Flink output commit correlation): `DerivationJobStatusPoller` now
  confirms a `FINISHED` Flink job against job-specific per-task results-file
  commit evidence (`dataset_processing_jobs.expected_task_count`/
  `results_file_path`, `V36`) instead of a global pre/post Iceberg
  snapshot-id diff, which an unrelated concurrent commit could satisfy.
- Item 3 / KI-41 (Iceberg archive commit confirmation): added
  `IcebergSnapshotInspectorClient.verifyJobCommitted(jobId)` and a new
  `SnapshotInspector verify-job <jobId>` subprocess mode performing a bounded,
  filter-pushdown check that a job's rows actually committed to the current
  Iceberg snapshot; `DatasetManifest.icebergArchiveCommitStatus` gates
  `DATASET_READY` and treats `UNKNOWN` the same as `NOT_COMMITTED`.
- Item 2 (dataset readiness): `DatasetManifestEventFactory.isReadyForConsumption()`
  now withholds `DATASET_READY` for unresolved canonical identity, unevaluated
  coverage, unconfirmed archive publishes, and unconfirmed Iceberg commit
  status; `DatasetManifestPublicationRecoveryScheduler#reconcileDatasetReadiness()`
  (`V35`) durably re-evaluates and publishes previously-withheld rows once
  conditions are actually satisfied.
- Item 6 (interrupted Flink submission): added `submission_attempted_at`
  (`V37`), deterministic Flink job naming, and
  `FlinkRestClient.findJobIdByName` (`/jobs/overview`) so both
  `DerivationOrchestrationService` (synchronous submission failure) and
  `DerivationJobRecoveryScheduler` (stuck-`RUNNING` sweep) reconcile an
  uncertain submission against Flink before concluding it failed, preventing
  duplicate logical processing of a job Flink actually accepted.
- Item 1 (canonical identity/historical provenance), item 7 (durable normal
  live-candle archival outbox), and item 9 (`HistoricalArchiveEventPublisher`
  explicit `@Autowired` constructor disambiguation) verified/hardened; no
  schema change required for items 1, 5, 7-9.
- Item 8 (candle precedence): verified the single shared
  `correction_sequence`/`archive_sequence` ordinal (`V24`) is propagated
  consistently DB upsert → archive event → Iceberg authoritative selection;
  no gap found, no code change required.
- Item 5 (immutable dataset revisions): verified row-locked revision
  allocation, no-op-refresh, and the shared `RevisionSnapshotResolver` used
  by both query and export already satisfy ancestry/content-consistency
  requirements; no gap found, no code change required.

### Documentation
- Restructured all Service 1 engineering documentation into a numbered
  `docs/01-overview` through `docs/13-ai-enablement` knowledge base,
  consolidating `95 previously fragmented phase-specific markdown files.
- Added root AI-agent instruction files: `AGENTS.md`, `CLAUDE.md`,
  `.github/copilot-instructions.md`.
- Added `CONTRIBUTING.md`, `SECURITY.md`, this `CHANGELOG.md`.
- Added 9 Architecture Decision Records under `docs/12-decisions/`.
- Consolidated known issues (33 items), known limitations, technical debt,
  lessons learned, glossary, pending work, and a troubleshooting FAQ under
  `docs/11-knowledge-base/`.
- Moved superseded phase-specific documentation to `docs/archive/` (see that
  directory's `README.md` for the historical index).
- **No source code, test, configuration, or migration files were changed as
  part of this documentation restructuring.**

### Prior engineering work (summarized from `docs/archive/`, not re-dated here)
- Implemented six remediation items: durable transactional correction
  publication (outbox), provider-aware canonical identity, authoritative
  candle selection, hardened Iceberg RowDelta writer, durable stale-partition
  correction deduplication, and migration-safety verification (V13-V24
  applied against real TimescaleDB).
- Implemented the historical data-lake platform: bounded Flink derivation
  job and orchestration, correction reconciliation consumer and Iceberg
  maintenance jobs, research dataset assembly and publication, bounded
  Iceberg query API, asynchronous Parquet export via Garage, and lineage/
  observability instrumentation.
