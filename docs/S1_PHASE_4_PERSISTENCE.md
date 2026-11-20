# Phase 4 — Live Market Data Persistence: Redis and TimescaleDB

**Scope:** Service 1 (market-data-service) only. Redis latest-quote state, TimescaleDB tick
persistence, write reliability, and cross-component data consistency.

**Baseline before this phase:** 56 Java test classes / 171 tests green (Phase 3 exit state).
**State after this phase:** 57 Java test classes / 182 tests green (11 new tests; zero
regressions). Rust workspace is untouched by this phase (confirmed: no Phase 4 change
touches `rust/`, and no Redis/TimescaleDB code exists on the Rust side).

**Kite auth note:** per the explicit instruction accompanying this mandate, no file under
`com.marketdata.kiteprovider`/`auth`/the WebSocket lifecycle was read or modified in this
phase. All changes are confined to `com.marketdata.persistence.*`,
`com.marketdata.common.models.QuoteSnapshot`, `com.marketdata.observability.metrics.*`, and
one new Flyway migration. This was verified by `git diff --stat` before writing this
document (see "Files changed" below) and by the full regression suite staying green.

---

## 1. Summary of changes

| # | Component | Decision | Reason / measurable benefit |
|---|-----------|----------|------------------------------|
| 1 | `RedisQuoteCacheWriter` | **REWRITE** | Previous version had no out-of-order protection (mandate-breaking) and silently swallowed all write failures. Full atomic CAS + metered failures. |
| 2 | `QuoteSnapshot` | **OPTIMIZE** (additive) | Added nullable `canonicalInstrumentId` field + `withCanonicalInstrumentId()`; fully backward compatible (old 10-arg constructor retained). |
| 3 | `TickEntity` | **OPTIMIZE** (additive) | Added nullable `canonicalInstrumentId` field + `withCanonicalInstrumentId()`; deliberately excluded from the dedup fingerprint; all 5 existing constructors retained and still compile/behave identically. |
| 4 | `PersistenceEventListener` | **OPTIMIZE** | Now resolves canonical instrument id once per event (reusing the Phase 3 `CanonicalInstrumentIdResolver`, no new DB/REST calls) and stamps it onto both the Redis snapshot and the persisted tick. |
| 5 | `market_ticks` schema | **INTRODUCE** (`V12__tick_canonical_identity_and_retention.sql`) | Added nullable `canonical_instrument_id UUID` column, one partial index, and a 90-day retention policy. |
| 6 | `JdbcTimescaleTickRepository` | **OPTIMIZE** | Insert/read paths carry the new column through; malformed canonical ids are defensively ignored (logged, not fatal). |
| 7 | `AsyncTimescaleBatchWriter` | **OPTIMIZE** | Added a `@PreDestroy` graceful-shutdown hook (`onShutdown()`) that calls the already-existing `drainAllRemaining()`; previously nothing invoked it on JVM shutdown. |
| 8 | `MarketDataMetricsFacade` / `MetricConstants` | **OPTIMIZE** (additive) | Three new counters: Redis write failures, stale-rejected updates, successful L2 writes. |
| 9 | Cross-component reconciliation (Rust output vs Kafka vs Redis vs TimescaleDB counts) | **NOT IMPLEMENTED** (see §4 below) | Scoped out this phase with an explicit rationale and recommended design rather than ship a fragile/unverified reconciliation service. **Update (E1, later remediation phase): the tick-count-across-pipeline-stages subset of this gap was implemented — see the "E1 update" addendum at the end of §5.** |

---

## 2. Redis latest quote state

### 2.1 Canonical identity + keying

- Key scheme (changed this phase): `mds:quote:{canonicalInstrumentId}` when the Phase 1
  mapping resolver (`CanonicalInstrumentIdResolver`, reused unmodified from Phase 3) has a hit
  for the tick's provider token; otherwise falls back to `mds:quote:token:{instrumentToken}`.
  Previously the only key scheme was the raw token
  (`mds:quote:{instrumentToken}`, **no namespace**) — this is a breaking key-format change,
  but is safe because the Redis cache is a pure derived/ephemeral read cache (18h TTL) with
  **zero existing callers of the read path** (`getLatestQuote`/`getAllL1Quotes` — confirmed via
  repo-wide grep; not wired to any controller or consumer today). No data migration was
  required or performed.
- Evidence: `RedisQuoteCacheWriter.redisKeyFor(QuoteSnapshot)`,
  `PersistenceEventListener.onNormalizedMarketEvent` (resolves
  `canonicalIdResolver.resolve(ProviderName.KITE, event.tick().instrumentToken())`, same call
  shape as the Phase 3 Kafka partitioner in `MarketDataPublishingServiceImpl`).
- **Classification: IMPLEMENTED AND VERIFIED** — `RedisQuoteCacheWriterTest.canonicalInstrumentIdDrivesRedisKeyWhenPresent` and the L1-keyed lookup tests pass; Kite is the only live provider so this is exercised end-to-end for the one production-active provider.

### 2.2 Atomic, timestamp-aware, out-of-order-protected update

- **L1 (in-memory):** `ConcurrentHashMap.merge()` compares `incoming.lastUpdated()` against
  the currently cached value and rejects (returns the existing value unchanged) unless the
  incoming timestamp is **strictly after** the existing one. This is lock-free and
  single-round -- no explicit locking, no read-then-write race window.
- **L2 (Redis):** a single atomic Lua script (`CAS_SCRIPT` in `RedisQuoteCacheWriter`) does
  GET-compare-SET of a sidecar `...:ts` marker key and the JSON quote payload in one round
  trip executed server-side by Redis — this is genuinely atomic (Lua scripts are
  single-threaded/non-interleaved in Redis), not a client-side read-then-write that could race
  under concurrent writers.
- Equal timestamps are treated as duplicates and rejected (idempotent no-op), consistent with
  "older event must not overwrite a newer quote" (equal is not "newer").
- If the L1 CAS rejects an update, the Redis write is **never dispatched at all** — avoids a
  wasted round trip for updates we already know are stale.
- **Evidence:** `RedisQuoteCacheWriterTest`:
  - `firstUpdateIsAcceptedAndWrittenThroughToRedis`
  - `newerUpdateReplacesOlderInL1AndIsWrittenThrough`
  - `staleOutOfOrderUpdateIsRejectedAndNeverReachesRedis`
  - `equalTimestampUpdateIsTreatedAsDuplicateAndRejected`
  - `batchUpdateAppliesCasSemanticsPerEntry`
- **Classification: IMPLEMENTED AND VERIFIED for L1 and for the writer's dispatch contract.**
  **IMPLEMENTED BUT NOT VERIFIED against a live Redis** for the Lua script itself — unit tests
  mock `RedisTemplate.execute(RedisCallback)` (there is no embedded/live Redis in this test
  run), so the script's own GET/SET semantics have not been exercised against a real Redis
  server in this phase. The script is intentionally simple (straight line, no loops/branches
  beyond one `if`) to minimize this risk, but running it once against a real Redis instance
  (`docker compose up redis` + a manual `EVAL`) before relying on it in production is a
  recommended follow-up, not yet done here.

### 2.3 Reliability (no more silent failure swallowing)

- Previous code: `log.debug(...)` only on any write exception — invisible in production logs
  at default log levels, no metric, no operator signal.
- Now: every L2 write failure increments `marketdata.persistence.redis.write.failures.total`
  (via `MarketDataMetricsFacade.incrementRedisQuoteWriteFailures()`) and logs at `WARN`,
  throttled to once per 30 seconds per writer instance to avoid log-flooding during a sustained
  outage (`AtomicLong lastFailureLogMillis` + CAS gate).
- Reconnection: handled transparently by Lettuce's default auto-reconnect behavior (unchanged,
  not reimplemented) — the 2-second command timeout (`RedisConfig`) already in place bounds how
  long a single write can block a virtual thread during an outage.
- Design choice, documented: Redis writes execute on the dedicated `virtualThreadExecutor`
  (unchanged from before this phase) — a Redis outage degrades to "L1 remains correct, L2 is
  stale until recovery" and **never blocks or drops a tick on the ingestion hot path**. This
  was true before this phase and remains true; this phase did not change the threading model.
- **Classification: IMPLEMENTED AND VERIFIED** —
  `RedisQuoteCacheWriterTest.redisWriteFailureIsMeteredAndDoesNotBlockOrThrow` and
  `getLatestQuoteReturnsEmptyAndMetersFailureOnRedisReadException`.

### 2.4 Batch updates

- `updateQuoteCacheBatch(List<QuoteSnapshot>)` added per mandate. **Honest limitation
  documented in the code and here:** this is a sequential per-key dispatch through the same
  CAS path, **not** a single pipelined Redis round trip. There is currently no batch producer
  on the ingestion hot path — ticks arrive one at a time from `PersistenceEventListener` — so a
  true `executePipelined` implementation would be speculative, untested-by-any-real-caller
  code. The method exists so a future batch producer (e.g., a snapshot-replay/backfill job)
  has a correct, CAS-respecting entry point without reinventing the comparison logic.
- **Classification: PARTIALLY IMPLEMENTED** — correct per-item semantics, not a genuine batch
  round trip. Upgrading to pipelining is straightforward if/when a real batch caller exists;
  not done here to avoid adding untested, uncalled complexity.

### 2.5 TTL / freshness

- Unchanged from before this phase: `QUOTE_TTL = Duration.ofHours(18)`, applied to both the
  data key and the new `:ts` marker key (added together, atomically, in the same Lua script
  call) so the two keys can never drift out of TTL-sync with each other.
- **Classification: IMPLEMENTED AND VERIFIED** (pre-existing behavior, re-verified unchanged).

---

## 3. TimescaleDB

### 3.1 Schema: canonical instrument identity

- New migration `V12__tick_canonical_identity_and_retention.sql`:
  - `ALTER TABLE market_ticks ADD COLUMN IF NOT EXISTS canonical_instrument_id UUID;` —
    nullable, **no FK** to `canonical_instruments` (deliberate: an FK constraint check on every
    row of a high-volume hot-path batch insert adds write-path latency/lock contention for a
    best-effort enrichment column; see the migration's own comment for the full rationale).
  - One partial index: `market_ticks_canonical_time_idx ON market_ticks
    (canonical_instrument_id, time DESC) WHERE canonical_instrument_id IS NOT NULL` — supports
    canonical-identity range queries without indexing the (likely large, during mapping
    ramp-up) set of NULL rows. This is the **only** new index added this phase, per the
    mandate's explicit "avoid excessive indexes" caution.
  - Retention policy: `add_retention_policy('market_ticks', INTERVAL '90 days')`, guarded by a
    `timescaledb_information.jobs` existence check so repeated Flyway runs across environments
    never fail the migration.
- **Historical rows are not backfilled.** Every row written before this migration has
  `canonical_instrument_id = NULL` and stays that way unless a separate backfill job is run.
  This is an explicit, documented gap, not an oversight — backfilling would require resolving
  each historical `(provider, token, time)` tuple against the versioned mapping history in
  `provider_instrument_mappings` (Phase 1), which is a nontrivial batch job outside this
  phase's scope.
- **Classification: IMPLEMENTED BUT NOT VERIFIED AGAINST A LIVE TIMESCALEDB.** The migration
  SQL was reviewed against the existing migration style (V9, V11) and the existing
  `JdbcTimescaleTickRepositoryIntegrationTest` pattern, but this phase did not have a running
  Postgres/TimescaleDB instance to actually apply `V12` and confirm `add_retention_policy`
  succeeds (it requires the `timescaledb` extension's background-job scheduler, which is not
  exercised by the existing integration test's setup, per repo inspection). **Recommended
  follow-up:** run `docker compose up timescaledb` + `./mvnw -o flyway:migrate` (or let the app
  boot against a live DB) once, and confirm `SELECT * FROM timescaledb_information.jobs WHERE
  hypertable_name = 'market_ticks'` shows the retention job.

### 3.2 Write path: entity, mapper, repository

- `TickEntity.canonicalInstrumentId` added as the 16th (final) record component. Deliberately
  **excluded** from `computeDeterministicTickId(...)`'s fingerprint inputs — the fingerprint
  defines tick identity/dedup from raw provider-observed fields only; a derived enrichment
  (which can itself change on a later mapping sync without the underlying tick being a
  different tick) must never perturb that identity.
- All 5 pre-existing `TickEntity` constructors are retained unchanged (delegate with
  `canonicalInstrumentId = null`); `DefaultPersistenceEntityMapper.toTickEntity(...)` is
  **unmodified** — enrichment happens at the single call site,
  `PersistenceEventListener.onNormalizedMarketEvent`, via the new
  `TickEntity.withCanonicalInstrumentId(String)` convenience method, which preserves the
  already-computed `tickId`.
- `JdbcTimescaleTickRepository`: `batchInsertTicks` now inserts a 16th column
  (`canonical_instrument_id`); the row mapper reads it back defensively (try/catch around
  `rs.getObject(...)`, degrades to `null` rather than failing the whole row read if the column
  is somehow absent — defensive against a Flyway migration not yet having run in some
  environment). A malformed (non-UUID) string is logged and ignored rather than thrown
  (`parseCanonicalId`).
- **Classification: IMPLEMENTED AND VERIFIED** (compiles, all existing persistence tests still
  pass unmodified — `TickEntity`'s backward-compatible constructors mean zero test-file changes
  were needed for the 5 pre-existing call sites across the test suite).

### 3.3 Everything else in §2 of the mandate (batching, pooling, retry, indexing strategy)

This was **already robust before Phase 4** (confirmed by direct file inspection, not assumed):
bounded batching (`TickBatchBuffer`, `marketdata.buffer.batch-flush-size: 1000`), HikariCP
pooling (`maximum-pool-size: 25`, `minimum-idle: 10`), dual-tier disk-spool retry on DB failure,
and the existing primary-key-only indexing strategy (no redundant secondary indexes on
`market_ticks` before this phase). No changes were made to these — **RETAIN** decision, no
measurable deficiency found.

**Correction (E2, later remediation phase):** the "HikariCP pooling" claim above was only
partially accurate — see the "E2 update" addendum at the end of §4.1 for a real defect found
in how the pool was actually constructed (not in the pool-sizing numbers themselves).

---

## 4. Write reliability

### 4.1 Bounded batching, backpressure, retry, failure isolation

**RETAIN** — already implemented and verified in Phase 0-era code, re-confirmed this phase by
direct reading of `AsyncTimescaleBatchWriter` and `TickBatchBuffer`: lock-free bounded buffer,
size/interval-triggered flush, dual-tier atomic-temp-then-move disk spool on DB failure,
fail-stop (not silent drop) when both the DB and both spools fail. No gap found here beyond the
shutdown hook addressed below.

### 4.2 Graceful shutdown (the one real gap found)

- **Gap (confirmed by direct inspection):** `drainAllRemaining()` existed and was fully correct
  (synchronous, no executor dependency, safe to call from a shutdown thread) but **nothing
  called it**. A clean JVM shutdown (SIGTERM/container stop) would lose any ticks buffered but
  not yet flushed by the size/interval triggers.
- **Fix:** `AsyncTimescaleBatchWriter.onShutdown()`, annotated `@PreDestroy`, calls
  `drainAllRemaining()` and catches/logs (never rethrows) any exception it raises — a shutdown
  hook that throws can abort the rest of Spring's bean-destruction sequence (e.g., the
  datasource/connection pool bean's own `@PreDestroy`), which would be a worse outcome than a
  logged failure.
- **Evidence:** `AsyncTimescaleBatchWriterTest.shutdownHookDrainsBufferedTicksBeforeExit`,
  `shutdownHookNeverThrowsEvenWhenDrainFailsHard`.
- **Classification: IMPLEMENTED AND VERIFIED.**

### E2 update (later remediation phase) — implemented

**Finding (confirmed by direct inspection of `DataSourceConfig.java` and
`application.yml`):** `DataSourceConfig.dataSource()` was a `@Bean @Primary` method that built
the pool from a hand-constructed `HikariConfig` with pool size/timeout values hardcoded
directly in Java (`maximumPoolSize=25`, `connectionTimeout=20000`, etc.). The
`spring.datasource.hikari.*` block in `application.yml` — which looked like the live,
operator-tunable configuration — was **never actually read**; it was dead/misleading
configuration. An operator editing `application.yml` to change pool size or timeout during an
incident would have had **zero effect**, because the `@Primary` bean never bound to it.

- **Root cause:** the bean used `new HikariConfig()` + manual setters instead of letting Spring
  bind `spring.datasource.hikari.*` onto it.
- **Fix:** `DataSourceConfig.dataSource()` is now annotated
  `@ConfigurationProperties(prefix = "spring.datasource.hikari")` on a plain `HikariDataSource`
  instance (the same binding mechanism Spring Boot's own Hikari autoconfiguration uses), with
  only `jdbcUrl`/`username`/`password`/`driverClassName` still set explicitly from
  `spring.datasource.*`. `application.yml`'s hikari block now actually takes effect.
- **Connection-timeout change, with rationale (not just cosmetic cleanup):** `connection-timeout`
  was `20000` (20s) and, now that it is finally live, was assessed as too slow for the fast-
  recovery objective: during a full TimescaleDB outage, `AsyncTimescaleBatchWriter`'s batch
  flush would block up to 20s per attempt waiting for a pool connection before falling back to
  the disk spool, hurting both recovery latency and P99 predictability during an outage window.
  Reduced to `5000` (5s) — still generous for transient network blips, far faster to fail over
  to the already-correct spool path during a genuine outage. `max-lifetime` (1200000) and
  `validation-timeout` (3000), previously also only hardcoded in Java and absent from the yml
  block, were added to the yml block so no previously-effective value was silently lost.
- **Scope/limitation, stated honestly:** this is a configuration-binding fix, not independently
  unit-testable without a live connection pool (no new test was written for it — a test
  asserting "the yml value made it onto the bean" would just be re-testing Spring's own
  `@ConfigurationProperties` binding, not this service's logic). Verified instead by: (a) a
  clean compile, (b) full existing suite still green post-change (confirms no other component
  depended on the old hardcoded bean shape), (c) manual reading of Spring's documented
  `@ConfigurationProperties`-on-`@Bean` binding semantics for Hikari, which is the identical
  pattern Spring Boot's own `DataSourceConfiguration.Hikari` autoconfiguration class uses
  internally. The actual behavioral effect under a real DB outage (does failover to spool now
  measurably happen faster) remains **not verified against a live TimescaleDB outage** in this
  environment (no reachable Docker daemon for Testcontainers here) — flagged as a remaining
  verification gap, not claimed as proven.

### 4.3 No silent loss of drained batches

**RETAIN / re-verified** — checkpoint advancement is still only ever called after a confirmed
durable write (DB commit or disk spool), never before and never on total failure. This
invariant was already covered by `AsyncTimescaleBatchWriterTest` before this phase and remains
true (all 4 pre-existing tests in that class still pass unmodified).

---

## 5. Data consistency (reconciliation)

The mandate requires reconciling counts across **Rust output, Kafka published, Kafka
consumed, Redis updates, and TimescaleDB inserts**, with documented expected differences.

**Classification: NOT IMPLEMENTED — scoped out this phase, with rationale.**

What exists today: `EodReconciliationService` reconciles **1-minute candles** against an
authoritative historical provider (price/volume tolerance check, backfill/republish on
mismatch) — this is a different reconciliation (candle-vs-provider), not the
tick-count-across-pipeline-stages reconciliation the mandate describes. No existing component
cross-checks event counts between Rust output, Kafka, Redis, and TimescaleDB.

**Why this was not built this phase (honest tradeoff, not an oversight):**

1. A correct implementation requires authoritative counters at each stage that are not
   universally available yet:
   - Rust-side emitted-event count: exists in the Rust data-plane's own metrics (Phase 3), but
     there is no existing Java-side ingestion of that specific counter.
   - Kafka published count: available via the existing `PublishingMetricsRecorder`/producer
     metrics (Phase 3), but not currently exported to a place a Java reconciliation job could
     read alongside the others.
   - Kafka consumed count: no dedicated consumer-side counter exists for the
     tick-normalization consumer today.
   - Redis updates: now metered this phase (`REDIS_QUOTE_WRITES_TOTAL`,
     `REDIS_QUOTE_STALE_REJECTED_TOTAL`) — the stale-rejected counter is itself part of the
     "expected difference" (a rejected update is not a bug, it is correct out-of-order
     protection) and must be subtracted out, not treated as a discrepancy.
   - TimescaleDB inserts: available via `batchInsertTicks`'s return value, but not currently
     aggregated into a running total exposed anywhere.
2. Building a reconciliation service against partially-available, inconsistently-shaped
   counters this phase risked shipping something that *looks* authoritative but silently
   produces wrong "discrepancy" numbers — worse than clearly stating the gap, consistent with
   this project's established "do not claim verified completion without evidence" discipline.

**Recommended design for a follow-up phase** (not implemented, provided for planning):
a scheduled `PipelineConsistencyReconciliationService` that, per time window:
- reads Rust-emitted-count and Kafka-published-count from the existing Micrometer registry
  (both already recorded, just not yet correlated),
- reads Kafka-consumed-count by adding one counter increment at the existing tick-consumption
  entry point (`PersistenceEventListener.onNormalizedMarketEvent` — a single line),
- reads Redis-accepted-count (`REDIS_QUOTE_WRITES_TOTAL`, already added this phase) and treats
  `REDIS_QUOTE_STALE_REJECTED_TOTAL` as an **expected**, subtracted difference, not a bug,
- reads TimescaleDB-inserted-count via a new running total wrapping
  `tickRepository.batchInsertTicks(...)`'s return value (currently only logged, not
  accumulated),
- and documents three concrete **expected, non-bug differences**: (a) data-quality drops
  between Rust and Kafka (already metered via `QUALITY_DROPS_TOTAL`), (b) `ON CONFLICT DO
  NOTHING` idempotent duplicate suppression in TimescaleDB (a replayed/retried tick is correctly
  not re-counted), and (c) the Redis stale-rejection count above.

### E1 update (later remediation phase) — implemented

The tick-count-across-pipeline-stages subset of the above recommended design was implemented:

- Two new counters were added at the exact call sites this document already identified, with
  no new infrastructure: `MetricConstants.PERSISTENCE_LISTENER_EVENTS_TOTAL` (incremented once
  per event in `PersistenceEventListener.onNormalizedMarketEvent` — the single line this
  document predicted) and `MetricConstants.PERSISTENCE_DB_INSERTED_TOTAL` (a running total
  added in `AsyncTimescaleBatchWriter.persistBatchSafely`'s success branch, wrapping
  `tickRepository.batchInsertTicks(...)`'s existing return value).
- A new read-only `PipelineConsistencyReconciliationService`
  (`com.marketdata.recovery.reconciliation`) runs on a `@Scheduled` interval (default 60s,
  `marketdata.recovery.reconciliation.pipeline-check-interval-ms`), reading only
  already-registered Micrometer counters (quality passed/quarantined/duplicates, publish
  success/failed/dropped, the two new counters above, Redis writes/stale-rejected) — no new
  database table, Kafka topic, or external service was introduced.
- It computes `unexplainedPublishGap = qualityPassed - (publishSuccess + publishFailed +
  publishDropped)` and `unexplainedDbGap = persistenceListenerEvents - dbInserted`, and only
  WARNs when the gap exceeds a configurable relative tolerance
  (`marketdata.recovery.reconciliation.pipeline-gap-tolerance`, default 1%) of total volume —
  this avoids false-positiving on routine async-buffering lag (ticks sitting in
  `TickBatchBuffer`, not yet flushed) while still catching a genuine multi-percent loss.
- **What this does NOT cover** (explicitly, consistent with the mandate's "do not fabricate"
  instruction): the Rust-side emitted-event count is still not ingested into this Java service
  — the Rust sidecar publishes to its own isolated topic (see D4 finding) and is not part of
  the live Kite ingestion path today, so there was no live Rust counter to reconcile against in
  this environment. Kafka-*consumer*-side counts (a separate consumer group actually reading
  back off the topic, e.g. in S2) are also out of scope for S1 by the mandate's own service
  boundaries. This closes the **intra-S1** tick-accounting gap only.
- Tests: `PipelineConsistencyReconciliationServiceTest` (4 tests, pure `SimpleMeterRegistry`,
  no live broker/DB needed) — no-gap baseline, routine-lag tolerance, genuine-gap detection,
  and scheduled-run snapshot exposure.

---

## 6. Tests added this phase

| Test class | New tests | Covers |
|---|---|---|
| `RedisQuoteCacheWriterTest` (new file) | 9 | first-write accept, newer-replaces-older, stale-rejected (never reaches Redis), equal-timestamp duplicate rejection, batch CAS semantics, canonical-id-driven keying, write-failure metering without throwing, L2 fallback read on L1 miss, read-failure metering |
| `AsyncTimescaleBatchWriterTest` (extended) | 2 | shutdown hook drains buffered ticks; shutdown hook never propagates a FAIL-STOP exception |

Full suite: **57 classes / 182 tests, 0 failures, 0 errors** (`./mvnw.cmd -q -o test`).

### Not covered (explicitly, per mandate §5's list) — honest gaps

- **Redis outage / PostgreSQL outage / TimescaleDB restart against a live instance**: not run
  — no live Redis/Postgres/TimescaleDB instance was started this phase (Docker Compose was not
  invoked; the mandate instructed not to reinstall Docker, and running the full stack was out
  of this phase's read/explore-then-implement budget). All failure-path tests use mocked
  `RedisTemplate`/`TimescaleTickRepository` throwing simulated exceptions — this verifies the
  *application's* reaction to a failure, not the actual failure/recovery behavior of a real
  Redis/Postgres process (e.g., real Lettuce reconnect timing, real Postgres connection-pool
  exhaustion behavior). **BLOCKED BY EXTERNAL DEPENDENCY** (no live DB/Redis available in this
  session) for true integration-level outage tests.
- **High-volume write load test**: not run this phase (would require a live TimescaleDB
  instance + sustained load generation, out of scope for a mocked-repository unit-test pass).

---

## 7. Files changed this phase

- `src/main/java/com/marketdata/persistence/writer/RedisQuoteCacheWriter.java` (rewritten)
- `src/main/java/com/marketdata/common/models/QuoteSnapshot.java` (additive field)
- `src/main/java/com/marketdata/persistence/entity/TickEntity.java` (additive field)
- `src/main/java/com/marketdata/persistence/writer/PersistenceEventListener.java` (canonical-id resolution wiring)
- `src/main/java/com/marketdata/persistence/writer/AsyncTimescaleBatchWriter.java` (shutdown hook)
- `src/main/java/com/marketdata/persistence/repository/JdbcTimescaleTickRepository.java` (new column read/write)
- `src/main/java/com/marketdata/observability/metrics/MarketDataMetricsFacade.java` (3 new counters)
- `src/main/java/com/marketdata/observability/metrics/MetricConstants.java` (3 new constants)
- `src/main/resources/db/migration/V12__tick_canonical_identity_and_retention.sql` (new)
- `src/test/java/com/marketdata/persistence/writer/RedisQuoteCacheWriterTest.java` (new)
- `src/test/java/com/marketdata/persistence/writer/AsyncTimescaleBatchWriterTest.java` (extended)

**Not touched:** anything under broker/auth/WebSocket packages, Rust workspace, Kafka producer
configuration, candle processing, instrument mapping sync. This was a deliberate scope
boundary honoring the "Kite auth was working correctly" note.

---

## 8. Acceptance criteria review

| Criterion | Status |
|---|---|
| Latest quote state is correct | **MET** — L1 CAS verified by test; L2 CAS script logic reviewed but not live-Redis-verified (§2.2) |
| Older updates cannot overwrite newer state | **MET** (L1 verified; L2 Lua script not live-verified) |
| Persisted ticks retain canonical identity and precision | **MET** — `canonical_instrument_id` column added, nullable by design on mapping-miss; `BigDecimal`/`NUMERIC` precision untouched |
| Database failures are recoverable | **MET** (pre-existing, re-verified) |
| No unexplained event-count discrepancy | **NOT MET** — no cross-stage reconciliation implemented (§5); expected-difference sources are identified and documented but not yet measured by any running service |

## 9. STOP

Per the mandate, this phase stops here. Do not begin further work without explicit approval.
