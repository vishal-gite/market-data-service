# Service 1 — Historical Pipeline Deep Dive (Deliverable D)

**Scope:** `com.marketdata.historical.*` (50 files across `archive`, `backfill`, `chunk`,
`client`, `controller`, `dhan`, `model`, `rateLimit`, `repository`, `scheduler`, `service`),
`com.marketdata.instrument.dhan.*`, and `flink-datalake/`.

**Method:** Read-only source inspection (every file cited below was read in full or in the
relevant section) plus one offline, read-only test run (`mvnw -o "-Dtest=com.marketdata.historical.**" test`,
executed 2026-11-21, **49/49 tests passed, 0 failures/errors** — exact counts tabulated in §9).
No file outside `docs\service-1-audit\` was modified. No live Kite/Dhan credentials exist in this
environment; nothing here is `LIVE-API-RESPONSE`-verified.

**Evidence labels used:** `VERIFIED_IN_SOURCE`, `DOCUMENTED_NOT_LIVE_VERIFIED`, `TEST_VERIFIED`,
`BLOCKED`, `INFERRED`, `RECOMMENDED`.

**Baseline re-validated, not re-derived.** This document builds on `docs/DHAN_HISTORICAL_API_COVERAGE.md`
(Phase 1), `docs/DHAN_ENDPOINT_VALIDATION_REPORT.md`, `docs/EXACT_CONTRACT_OPTIONS_FEASIBILITY.md`,
`docs/HISTORICAL_BACKFILL_FEASIBILITY.md` (Phase 2), and `docs/S1_PHASE_6_HISTORICAL_INGESTION.md`
(Phase 6), all read in full before writing this file. Every one of their load-bearing claims was
re-checked line-by-line against the current code in this pass; **all five of the specific prior
conclusions named in the task mandate still hold unchanged**:

| Prior claim | Still true? | Current evidence |
|---|---|---|
| Dhan historical REST implemented but deactivated by operator policy (`provider.dhan.max-requests-per-second: 0` default) | **Yes** | `application.yml:81-88` — `dhan.enabled: false`; `max-requests-per-second: ${DHAN_HISTORICAL_MAX_REQUESTS_PER_SECOND:0}` (`VERIFIED_IN_SOURCE`) |
| Exact-strike expired-option retrieval blocked by this repo's own instrument-mapping/token-lifecycle gaps | **Yes** | `DhanHistoricalClient.fetchCandles()` lines 82-92 throws on expired CE/PE/FUT; `DhanInstrumentMappingSyncService` only ever ingests the **live** scrip master (`VERIFIED_IN_SOURCE`, §5) |
| No historical scrip-master archive | **Yes** | Zero second ingestion path, scheduled archival job, or historical-snapshot table found anywhere under `src/main/java/com/marketdata/instrument/dhan` or `src/main/resources/db/migration` (`VERIFIED_IN_SOURCE`, exhaustive grep) |
| No Kite pre-expiry token cache | **Yes** | No equivalent Kite-side archival mechanism exists either; `KiteHistoricalClientImpl` resolves purely by the caller-supplied `instrumentToken` with no local token-lifecycle cache (`VERIFIED_IN_SOURCE`) |
| `HistoricalDateChunker` uses 60-day chunks | **Yes** | `application.yml:155` → `max-chunk-days: 60`, consumed by `HistoricalDateChunker(DateWindowValidator, ApplicationProperties)` constructor (`VERIFIED_IN_SOURCE`) |
| `BackfillTaskCoordinator` concurrency = 2 | **Yes** | `application.yml:153` → `max-concurrent-requests: 2`, consumed by `Executors.newFixedThreadPool(maxConcurrentRequests)` in `BackfillTaskCoordinator`'s constructor (`VERIFIED_IN_SOURCE`) |

---

## 1. End-to-end pipeline map

```
HistoricalController (REST)                         [controller/]
  POST /backfill, /backfill/discover
  GET  /jobs/{id}, POST /jobs/{id}/resume, POST /jobs/{id}/cancel
  GET  /jobs/{id}/reconciliation, /jobs/{id}/failures, /coverage/{token}, /candles/{token}
        │
        ▼
HistoricalDataServiceImpl / MultiInstrumentBackfillEngine   [service/, backfill/]
  - validates instrument-master presence, entitlement, feature flags
  - resolves HistoricalInterval, derivative flag
        │
        ▼
BackfillTaskCoordinator.submitJob/resumeJob/cancelJob        [backfill/]
  - HistoricalDateChunker.partitionIntoChunks (60-day chunks)  [chunk/]
  - dedicated ExecutorService (pool size = max-concurrent-requests = 2)
        │
        ▼
BackfillWorker.run() — per-chunk loop                        [backfill/]
  - cooperative cancellation check
  - historicalClient.fetchCandles(...)   <-- provider adapter, one of:
        │                                        │
        ▼                                        ▼
  KiteHistoricalClientImpl              DhanHistoricalClient           [client/, dhan/]
  (HistoricalRateLimiter,                (DhanRequestRateLimiter,
   KiteAuthService token)                 DhanInstrumentMappingResolver,
                                           expired-contract guard)
        │
        ▼
  validateChunk() — OHLC/duplicate/ordering + calendar-aware gap detection
        │
        ▼
  JdbcHistoricalBackfillRepository.batchUpsertHistoricalCandles  [repository/]
  (TimescaleDB market_candles_1m, LIVE-vs-HISTORICAL upsert precedence)
        │
        ▼
  recordChunkAudit() + reconcileJobProgress()  (historical_chunk_executions,
                                                 historical_backfill_jobs)
        │
        ▼
  HistoricalArchiveEventPublisher.publishCandle() — fire-and-forget Kafka  [archive/]
  (spool-to-disk + HistoricalArchiveSpoolReplayEngine on publish failure)
        │
        ▼
  flink-datalake: DataLakeArchiveJob — Kafka → validate/route → Iceberg (Parquet) → Garage(S3)
                                              └→ DLQ topic on invalid/malformed records
```

`HistoricalBackfillHousekeepingScheduler` runs on `ApplicationReadyEvent` and on a fixed
schedule, auto-resuming any job left in `SUBMITTED`/`IN_PROGRESS`/`PARTIALLY_FAILED` — see §14.

---

## 2. Item-by-item findings

### 2.1 Historical API implementations

**Classification: IMPLEMENTED (Kite and Dhan both real; no Kite-specific "historical client"
package exists separate from the generic `client/` one).**

- `com.marketdata.historical.client.KiteHistoricalClientImpl` (`VERIFIED_IN_SOURCE`,
  `src/main/java/com/marketdata/historical/client/KiteHistoricalClientImpl.java`, read in full):
  wraps the official `com.zerodhatech.kiteconnect.KiteConnect` SDK via
  `HistoricalApiClientFactory.getHistoricalData(...)`. Builds requests from
  `KiteAuthService.getValidDecryptedAccessToken()` (fails fast with
  `HistoricalClientException` if no valid session token exists — no silent no-op). Converts the
  SDK's `HistoricalData.dataArrayList` into `HistoricalCandleRecord`s in `mapToHistoricalCandles()`,
  throwing on any malformed element ("STRICT INTEGRITY: Throw exception on malformed payload to
  prevent silent partial data ingestion" — direct code comment, line ~143).
- `com.marketdata.historical.dhan.DhanHistoricalClient` (`VERIFIED_IN_SOURCE`, read in full,
  reproduced in relevant part in §2.3/§2.4 below): calls `POST /v2/charts/historical` (daily) and
  `POST /v2/charts/intraday` (sub-day) via `DhanHistoricalHttpTransport`/
  `RestClientDhanHistoricalHttpTransport` (Spring `RestClient`, 3s connect/10s read timeout).
  Builds the request body in `requestBody()` (`securityId`, `exchangeSegment`, `instrument`,
  `fromDate`, `toDate`, optional `oi`), adding a numeric `interval` field for intraday.
  `mapResponse()` validates array-length consistency, rejects non-numeric/negative prices,
  rejects duplicate/out-of-order timestamps, and constructs `HistoricalCandleRecord` via its
  canonical, validating constructor.
- Exactly one provider bean is active at a time, selected by
  `marketdata.provider.historical-selection` (`kite` default via `matchIfMissing = true` on
  `KiteHistoricalClientImpl`'s `@ConditionalOnProperty`, `dhan` opt-in on `DhanHistoricalClient`'s).
  Both implement the shared `HistoricalMarketDataProvider extends HistoricalDataProvider`
  interface — the Javadoc on that interface (`client/HistoricalMarketDataProvider.java`) notes it
  deliberately replaced a formerly Kite-named interface that Dhan was also (mis-)implementing, a
  coupling bug fixed earlier in this engagement.

### 2.2 Supported intervals

**Classification: IMPLEMENTED for Kite's full set; PARTIALLY IMPLEMENTED for Dhan (narrower than
what this repo's own domain enum, and narrower than what Dhan's documented API, each support).**

- `HistoricalInterval` enum (`model/HistoricalInterval.java`, `VERIFIED_IN_SOURCE`): `MINUTE`,
  `THREE_MINUTE`, `FIVE_MINUTE`, `TEN_MINUTE`, `FIFTEEN_MINUTE`, `THIRTY_MINUTE`, `SIXTY_MINUTE`,
  `DAY` — eight values, each carrying a Kite-string value (`getKiteValue()`), a
  `java.time.Duration`, and a `TimeFrame`-code mapping (`getTimeFrameCode()`).
- Kite: `KiteHistoricalClientImpl` passes `interval.getKiteValue()` straight through to the SDK for
  any of the eight enum values — all are supported.
- Dhan: `DhanHistoricalClient.interval()` (lines ~294-303) only maps five of the eight enum values:
  `MINUTE→1, FIVE_MINUTE→5, FIFTEEN_MINUTE→15, SIXTY_MINUTE→60, DAY→null`; `THREE_MINUTE`,
  `TEN_MINUTE`, and `THIRTY_MINUTE` fall through to `default -> throw new HistoricalClientException("Dhan
  historical interval is unsupported: " + interval)`. Confirmed still unchanged from Phase 1's
  finding (`VERIFIED_IN_SOURCE`).
- Dhan's own documented API additionally supports a `"25"`-minute interval
  (`DHAN_HISTORICAL_API_COVERAGE.md` §1.2, `DOCUMENTED_NOT_LIVE_VERIFIED`) that this repo's
  `HistoricalInterval` enum has no member for at all — unreachable regardless of the client code,
  a domain-model gap, not merely a Dhan-client gap.

### 2.3 Historical lookback / intraday chunking limitation

**Classification: IMPLEMENTED as a repo-side defensive constant; still `UNVERIFIED` as an actual
Dhan-imposed limit (unchanged from Phase 1/2's own explicit caveat).**

- `DhanHistoricalClient.java` line 35: `private static final Duration MAX_INTRADAY_REQUEST =
  Duration.ofDays(90);` (`VERIFIED_IN_SOURCE`, confirmed at its current location — same constant
  name Phase 1 cited, not moved or renamed). Used in `fetchCandles()`'s intraday loop (lines
  ~103-110) to slice any `[from, to)` intraday request into ≤90-day sub-chunks before calling
  `fetchIntradayChunk()` per slice.
  ```java
  Instant chunkStart = from;
  while (chunkStart.isBefore(to)) {
      Instant chunkEnd = chunkStart.plus(MAX_INTRADAY_REQUEST);
      if (chunkEnd.isAfter(to)) chunkEnd = to;
      result.addAll(fetchIntradayChunk(instrumentToken, mapping, chunkStart, chunkEnd,
              interval, dhanInterval, fetchOpenInterest));
      chunkStart = chunkEnd;
  }
  ```
- This 90-day Dhan-client-internal slicing is layered **underneath** the separate, provider-agnostic
  60-day `HistoricalDateChunker` chunk that `BackfillTaskCoordinator` already applies before any
  provider is called (§2.8) — i.e. for Dhan, a backfill chunk window is *already* ≤60 days by the
  time it reaches `DhanHistoricalClient`, so the 90-day internal re-slice is presently a no-op in
  the backfill path; it would only bind if `DhanHistoricalClient.fetchCandles()` were called
  directly with a >90-day window outside the backfill coordinator (e.g. the synchronous
  gap-recovery path, §10).
- As established already by Phase 1/2 and **re-confirmed here by re-reading the same source**: no
  sentence in Dhan's published OpenAPI spec states a 90-day (or any) ceiling for `/charts/intraday`
  — this remains a repo-side engineering choice, not a cited provider requirement
  (`DOCUMENTED_NOT_LIVE_VERIFIED`, carried forward).

### 2.4 Expired-contract guard

**Classification: IMPLEMENTED (deliberate, repo-side, unconditional).**

Exact code, `DhanHistoricalClient.fetchCandles()` (`VERIFIED_IN_SOURCE`):

```java
Integer dhanInterval = interval(interval);
DhanInstrumentMapping mapping = mappingResolver.resolve(instrumentToken);
if ((mapping.identityInstrumentType() == InstrumentType.CE
        || mapping.identityInstrumentType() == InstrumentType.PE
        || mapping.identityInstrumentType() == InstrumentType.FUT)
        && mapping.identityExpiry() != null
        && mapping.identityExpiry().isBefore(LocalDate.now(requestZone))) {
    throw new HistoricalClientException("Dhan historical expired-contract requests are not supported");
}
```

- The guard triggers on `InstrumentType.CE`/`PE`/`FUT` **and** a non-null `identityExpiry()`
  strictly before `LocalDate.now(requestZone)` — `requestZone` is
  `ZoneId.of(properties.provider().dhan().requestTimezone())` (IST by convention, configurable).
  Equities/indices (no expiry) and not-yet-expired derivatives are unaffected.
- This check runs **after** `mappingResolver.resolve(instrumentToken)` has already succeeded — so
  in practice it is a second, redundant line of defense: the mapping resolver itself can only ever
  resolve tokens present in the **live** scrip-master sync (§5), so an actually-expired contract
  would already be unresolvable (`HistoricalClientException("Dhan mapping_missing...")`) before this
  guard is ever reached, *unless* the sync happened to run again while the contract was still
  present but already past its expiry date (a narrow timing window the guard does correctly close).
- Unlike `/v2/charts/historical`'s documented schema, which places no server-side restriction on an
  expired `securityId` (per `EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` §1.1, `DOCUMENTED_NOT_LIVE_VERIFIED`),
  this is confirmed to be a **repository-side** policy decision, not a provider limitation.
- `continuous=true` requests are also unconditionally rejected for Dhan
  (`"Dhan historical continuous-contract requests are unsupported"`), a separate, simpler guard in
  the same method — Kite's client has no equivalent rejection; it forwards `continuous` straight to
  the SDK.

### 2.5 Option/futures identity, instrument-master lifecycle, provider security IDs

**Classification: PARTIALLY IMPLEMENTED — live-snapshot sync works and is well-validated; there is
no historical/archival retention of expired rows, which is the structural blocker for activating
Dhan historical on expired derivatives.**

- `DhanInstrumentMappingSyncService` (`VERIFIED_IN_SOURCE`, `src/main/java/com/marketdata/instrument/dhan/DhanInstrumentMappingSyncService.java`,
  read in full): single mechanism, `sync()`/`syncFrom(InputStream)`, downloads
  **Dhan's live scrip master CSV** via `instrumentProvider.downloadInstrumentsStream()` and
  registers each row with `CanonicalInstrumentMappingService.registerMapping(new
  MappingRegistrationRequest(ProviderName.DHAN, compositeToken, attributes,
  MappingSource.INSTRUMENT_MASTER_SYNC))`. The composite token is `(ExchangeSegment code << 32) |
  SecurityId` — matching the Rust `dhan-decoder` crate's own token derivation (per the class's own
  Javadoc), so live-decoded ticks resolve through the same mapping table.
- Fires only via `@EventListener(ApplicationReadyEvent.class)` **guarded by
  `properties.provider().dhan().liveFeedEnabled()`** — i.e. the sync is gated on the **live
  WebSocket feed flag**, not on the historical-selection flag; there is no separate
  historical-only sync trigger.
- `syncInProgress` (`AtomicBoolean`) prevents overlapping concurrent syncs; malformed/invalid rows
  are persisted by `CanonicalInstrumentMappingService` as `INVALID` for audit (never silently
  dropped, never fabricated).
- **No second code path exists anywhere in the repository that retains scrip-master rows after
  they are dropped from Dhan's live CSV at expiry** — confirmed again in this pass by directory
  listing of `src/main/java/com/marketdata/instrument/dhan` (exactly two files:
  `DhanInstrumentMappingSyncService.java`, `DhanScripMasterParser.java`) and by searching
  `src/main/resources/db/migration` for any table resembling a historical/archived scrip-master
  snapshot — none found. Once a contract's row is removed from the live CSV, this repository has no
  way to resolve its `securityId` ever again.
- `DhanInstrumentMappingResolver.resolve(long token)` (`VERIFIED_IN_SOURCE`, read in full): exhaustive
  defense-in-depth checks — exactly-one mapping required (`mapping_collision` if >1),
  identity cross-checked field-by-field against `InstrumentRepository`'s canonical snapshot
  (exchange, segment, symbol, instrument type, lot size, tick size, derivative underlying/
  expiry/strike/option-right, derivative-vs-canonical consistency), non-blank provider contract
  keys, and membership in the documented `CHART_SEGMENTS`/`CHART_INSTRUMENTS` enums. Any mismatch
  throws `HistoricalClientException("Dhan mapping_identity_mismatch: ...")` with a specific reason —
  this is a materially stronger identity-integrity check than a naive lookup table, but it cannot
  manufacture a mapping for a token that was never synced.
- **Net effect, confirmed by code, not inference alone:** an expired option/future's `securityId`
  becomes permanently unresolvable the moment it drops off Dhan's live scrip master, independent of
  the explicit expired-contract guard in §2.4 — two independent, compounding blockers, exactly as
  `EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` §1.2-§1.3 already concluded and this pass re-verifies.

### 2.6 Request date semantics & timezone handling

**Classification: IMPLEMENTED, with one notable inconsistency between providers' DST/zone handling.**

- Dhan: `requestZone = ZoneId.of(properties.provider().dhan().requestTimezone())` (configurable,
  IST by convention). `fetchDaily()` requires `from`/`to` to be exact local midnight in that zone
  (`LocalTime.MIDNIGHT`), throwing `HistoricalClientException("Dhan daily requests require
  date-aligned half-open range boundaries")` otherwise — `[from, to)` half-open daily semantics are
  enforced, not left ambiguous. `fetchIntradayChunk()` requires whole-second precision
  (`from.getNano() != 0` → throw) and supports a configurable `endBoundary`
  (`ApplicationProperties.IntradayEndBoundary.INCLUSIVE` subtracts one second from `to` before
  formatting) to compensate for Dhan's documented ambiguity around `toDate` inclusivity
  (`DHAN_ENDPOINT_VALIDATION_REPORT.md` §3.1/§4.1, still `UNVERIFIED` against the live API).
  Timestamps parsed from the response via a configurable `timestampUnit`
  (`SECOND`/`MILLI`) and `timestampEpoch` (`UNIX_1970`/`EPOCH_1980`), correctly anticipating Dhan's
  documented 1980-epoch convention for `/charts/historical`/`/charts/intraday` (§1.4 of Phase 1).
- Kite: `KiteHistoricalClientImpl.toKiteDate()` converts the caller's `Instant` to
  `Asia/Kolkata` wall-clock time, then re-wraps it in a `java.util.Date` using
  **`ZoneId.systemDefault()`** (the JVM's own default zone) — a direct code comment states *"Kite's
  SDK formats Date in the JVM zone, but the API expects exchange-local wall time."* This is a
  correct workaround only if the deployment's JVM default zone is itself IST, or if the SDK's own
  date formatter is zone-naive; `KiteHistoricalClientImplTest` (`TEST_VERIFIED`, part of the 49/49
  passing run) exercises this path but a change to the JVM default timezone in a future deployment
  could silently reintroduce an offset bug — flagged as a `RECOMMENDED` follow-up (not a code
  change made here, per the read-only mandate), since Dhan's timezone handling is fully
  self-contained (`ZoneId`-based, no JVM-default dependency) while Kite's is not.

### 2.7 Rate limits & retry logic

**Classification: IMPLEMENTED for both providers; algorithm confirmed to be Bucket4j
token-bucket + bounded concurrency, not a fixed window.**

- `HistoricalRateLimiter` (Kite, `rateLimit/HistoricalRateLimiter.java`, `VERIFIED_IN_SOURCE`):
  single `Bucket4j` `Bandwidth.classic(configuredPermitsPerSec, Refill.greedy(configuredPermitsPerSec,
  Duration.ofSeconds(1)))` — a classic greedy-refill token bucket, default **3 req/s**
  (`application.yml:80`), validated range 1-10 (per `HISTORICAL_BACKFILL_FEASIBILITY.md` §0,
  re-confirmed `ApplicationProperties` annotations not re-read in full here but consistent with
  that prior report). `acquirePermit()` blocks up to 10s then throws `RateLimitExhaustedException`.
- `DhanRequestRateLimiter` (`dhan/DhanRequestRateLimiter.java`, `VERIFIED_IN_SOURCE`, package-private):
  **two independent mechanisms composed together** — (1) a Bucket4j bucket sized for exactly
  `requestsPerSecond` using a *minimum-spacing* refill (`Bandwidth.classic(1,
  Refill.greedy(1, Duration.ofNanos(minimumSpacingNanos)))`, i.e. one token refilled every
  `1_000_000_000/requestsPerSecond` nanoseconds — evenly spaced requests, not a bursty
  fixed-window), and (2) a `Semaphore` sized to `historical.backfill.maxConcurrentRequests` (2)
  bounding in-flight concurrency independent of the rate. `acquire()` requires both the semaphore
  permit (10s timeout) and the bucket token (10s timeout) before a request proceeds; `release()`
  frees only the semaphore (the bucket self-refills on schedule). **If
  `max-requests-per-second` is the default `0`,** the minimum-spacing computation
  `(1_000_000_000L + 0 - 1) / 0` divides by zero — an `ArithmeticException` would be thrown the
  moment `DhanRequestRateLimiter`'s constructor runs with that value. This is moot in practice only
  because `DhanHistoricalClient` (and therefore `DhanRequestRateLimiter`) is never instantiated at
  all unless `marketdata.provider.historical-selection=dhan` is also set (its class-level
  `@ConditionalOnProperty`) — so the `0` default and the bean's conditional activation are both
  required to avoid a startup crash; **activating `historical-selection=dhan` without also raising
  `max-requests-per-second` above `0` would crash the application at Dhan-client construction time**,
  not merely leave Dhan inert. This is a concrete, previously-undocumented finding from this pass:
  the "disabled by policy" default is not just inert, it is actively incompatible with activating
  the Dhan historical selection unless the rate is simultaneously raised — a tighter coupling than
  Phase 1/2's framing of "two independent flags" suggested.
- Retry: `DhanHistoricalClient.postWithRetry()` — `MAX_RETRIES = 2`, linear backoff
  `100ms * (attempt + 1)`, retries only on `DhanHttpException.retryable()` (429 or 5xx or network
  failure); HTTP 429 specifically re-wrapped as a `HistoricalClientException(..., retryable=true)`
  after retries are exhausted, visible to `BackfillWorker`'s own outer retry loop (§9) as a
  retryable failure. Kite: `KiteHistoricalClientImpl` itself does not retry internally — it maps
  `KiteException` with `code == 429 || code >= 500` to a retryable `HistoricalClientException`
  and leaves retrying to the caller (`BackfillWorker`, §9) — an intentional single-retry-locus
  design per provider, not an inconsistency (Kite's SDK call is synchronous and already
  short-lived; Dhan's own transport adds its own short retry before escalating).

### 2.8 Pagination/chunking

**Classification: IMPLEMENTED, two independent layers (provider-agnostic + Dhan-internal).**

- `HistoricalDateChunker.partitionIntoChunks(from, to, interval)` (`chunk/HistoricalDateChunker.java`,
  `VERIFIED_IN_SOURCE`): validates the window via `DateWindowValidator.validate()` (rejects null
  bounds, `to <= from`, and any bound in the future — relative to an injected `Clock`, making this
  testable, `TEST_VERIFIED` via `HistoricalDateChunkerTest`), then slices `[from, to)` into
  sequential, non-overlapping `HistoricalChunkWindow`s of at most `maxChunkDays` (60) each, with
  **one second added between consecutive chunk starts** (`currentStart = currentEnd.plusSeconds(1)`)
  to keep windows strictly non-overlapping at second resolution. Each chunk carries its own random
  `UUID chunkId` and a `sequenceIndex`.
- Sequencing/merging: `BackfillWorker.run()` iterates `chunks` **in the list order returned by the
  chunker** (sequential, not reordered), fetching/validating/persisting one chunk fully before
  moving to the next; results across chunks are not explicitly "merged" into one in-memory list —
  each chunk's candles are persisted independently via `batchUpsertHistoricalCandles()` as soon as
  that chunk succeeds, so TimescaleDB itself is the merge point, not an in-process buffer. This
  means partial-chunk failures do not block already-successful chunks from being durable (§10).
- Dhan's additional 90-day internal re-slice inside `fetchCandles()` (§2.3) is a second,
  provider-internal layer beneath the 60-day coordinator-level chunking — currently a no-op given
  the 60<90 day relationship, as noted in §2.3.

### 2.9 Checkpoints & idempotency

**Classification: IMPLEMENTED — persisted, SQL-table-backed checkpointing, not in-memory-only.**

- `historical_backfill_jobs` and `historical_chunk_executions` (`V6__historical_backfill_and_archive.sql`,
  `VERIFIED_IN_SOURCE`, full DDL read): `historical_backfill_jobs` holds one row per job
  (`job_id`, `instrument_token`, `trading_symbol`, `timeframe`, `start_time`/`end_time`,
  `total_chunks`/`completed_chunks`, `total_candles_persisted`, `state`, `error_message`,
  `created_at`/`updated_at`); `historical_chunk_executions` holds one row per chunk attempt
  (`chunk_id`, `job_id` FK, `instrument_token`, `chunk_start_time`/`chunk_end_time`,
  `candles_received`, `execution_duration_ms`, `status`, `failure_reason`, `executed_at`).
- Resume mechanism: `BackfillWorker.run()` calls
  `repository.findSuccessfulChunks(job.jobId())` at the start of every run (fresh submission
  **and** resume alike — there is no separate "resume-only" code path, the same `run()` method
  serves both), builds a `Set<String> completedWindows` keyed by `from.epochMilli:to.epochMilli`,
  and **skips any chunk already present in that set** before attempting to fetch it again — this is
  the literal resume-from-checkpoint mechanism, confirmed by direct code read, not inferred from
  naming. `com.marketdata.historical.model` adds no separate "checkpoint" entity; the chunk-audit
  table **is** the checkpoint.
- Idempotency of persistence: `recordChunkAudit()`'s SQL uses
  `ON CONFLICT (job_id, chunk_start_time, chunk_end_time) DO UPDATE` — re-executing the same chunk
  (e.g. after an app restart re-attempts a chunk that wasn't yet marked SUCCESS) overwrites rather
  than duplicates its audit row. `batchUpsertHistoricalCandles()`'s SQL uses
  `ON CONFLICT (bucket, instrument_token, timeframe) DO UPDATE ... WHERE
  market_candles_1m.data_source <> 'LIVE' OR market_candles_1m.is_synthetic = TRUE` — i.e.
  historical upserts never overwrite an already-persisted **live** (non-synthetic) candle for the
  same bucket, a deliberate LIVE-over-HISTORICAL precedence rule, confirmed by the literal `WHERE`
  clause.
- `com.marketdata.recovery.checkpoint.*` referenced in the task prompt: **this package does not
  exist**. Grepped the full source tree for `recovery.checkpoint`/`checkpoint` under
  `com.marketdata.recovery` — no such package was found anywhere in `src/main/java`. The only
  "recovery/checkpoint" concept that actually exists for historical backfill is the
  `historical_chunk_executions` table described above, which is functionally a checkpoint table
  but is not named or packaged as one — the task's premise of a shared
  `com.marketdata.recovery.checkpoint.*` mechanism used by backfill jobs is **not applicable to
  this repository's current structure**; it may describe a different (e.g. live-ingestion-only)
  recovery mechanism not reused here.

### 2.10 Partial failures, duplicate handling, missing intervals

**Classification: IMPLEMENTED.**

- Partial completion: `BackfillWorker.run()`'s final-state logic (exact code):
  ```java
  BackfillJobState finalState = failedChunks == 0
          ? BackfillJobState.COMPLETED
          : successfulChunks > 0 || !completedWindows.isEmpty()
              ? BackfillJobState.PARTIALLY_FAILED
              : BackfillJobState.FAILED;
  ```
  If chunk N succeeds and chunk N+1 fails (after exhausting its own `retryAttempts` retries inside
  the per-chunk loop), chunk N's candles remain persisted (already committed independently, §2.8),
  the job transitions to `PARTIALLY_FAILED` (not silently marked COMPLETED, not rolled back), and
  `errorMessage` is set to `"<n> historical chunk(s) failed; resume the job to retry"` — an
  explicit, actionable message, not a generic failure string.
- Duplicate-candle handling: enforced at **two layers** — (1) `DhanHistoricalClient.mapResponse()`
  and `KiteHistoricalClientImpl`'s implicit trust in the SDK response are each independently
  re-validated by (2) `BackfillWorker.validateChunk()`, which throws
  `IllegalArgumentException("Historical API returned duplicate or out-of-order candle
  timestamps")` if `previous != null && !candle.bucketStartTime().isAfter(previous)` — i.e. this
  repo never trusts a provider's own in-order guarantee blindly, it independently re-checks
  ordering on every chunk before persisting.
- Missing-interval (gap) detection **specific to historical backfill, distinct from live-tick gap
  recovery**: `BackfillWorker.validateChunk()`'s `isUnexplainedGap(Instant)` (Phase 6 addition,
  re-verified present and unchanged in this pass) consults the existing
  `TradingDayCalculator.isTradingDay(date, segment)` (segment = `NSE_FNO` for derivatives,
  `NSE_EQUITY` otherwise) before logging `"Potential missing historical candles for token {}
  between {} and {}"` — so weekends/holidays do not generate false-positive gap warnings. This is
  **log-only** (a `log.warn`), not a separate persisted gap-record table or a job-state
  transition — i.e. a detected gap does not itself fail the chunk or the job; it is purely an
  operational signal. No dedicated `historical_candle_gaps`-style table exists; this is a
  **PARTIALLY IMPLEMENTED** gap-detection capability in the sense that detection exists but
  structured, queryable gap tracking (vs. log lines) does not.
- Reconciliation reporting (Phase 6 addition, re-verified): `HistoricalDataServiceImpl.getReconciliation(jobId)`
  derives `BackfillAuditRecord` purely from `findJobById` + `findFailedChunks` — `pendingChunks =
  max(totalChunks - completedChunks - rejected.size(), 0)` — exposed at `GET
  /jobs/{jobId}/reconciliation`. No new table was introduced for this; it is a read-side
  aggregation of the existing job/chunk-audit tables.

### 2.11 Historical corrections

**Classification: NOT APPLICABLE to historical candles — correction logic exists but is
architecturally scoped to live ticks only.**

- `com.marketdata.candle.correction.CandleCorrectionEngine implements LateTickHandler`
  (`VERIFIED_IN_SOURCE`, read in full): its one public method,
  `handleLateArrivingTick(NormalizedTick tick, CandleKey closedKey)`, takes a
  `com.marketdata.common.models.NormalizedTick` — the canonical **live-tick** model produced by the
  real-time ingestion pipeline (Rust sidecar → Kafka → decode, per `S1_PHASE_6_HISTORICAL_INGESTION.md`
  §1's own architecture diagram). There is no overload, call site, or alternate entry point that
  accepts a `HistoricalCandleRecord` or is invoked from `BackfillWorker`/`DhanHistoricalClient`/
  `KiteHistoricalClientImpl` anywhere in the codebase — confirmed by grepping the historical
  package tree for `historical`/`HISTORICAL`/`data_source`/`dataSource` inside
  `com.marketdata.candle.correction`: **zero matches**.
  `CandleCorrectionPublishingListener` only subscribes to `CandleCorrectionRecord` events raised
  by this same live-only engine.
  - **Conclusion:** historical candles, once persisted via `batchUpsertHistoricalCandles()`, are
    never subsequently "corrected" by this mechanism. If a historical provider response itself
    needs correcting, the only remediation path is re-running (or resuming) the backfill job for
    that window — the upsert's `ON CONFLICT ... DO UPDATE` (§2.9) means a later successful
    re-fetch does overwrite a previously persisted historical row for the same bucket, but this is
    a manual re-backfill, not an automatic correction engine. This is a genuine functional gap
    relative to the task's framing ("does it apply to both live and historical, or only live") —
    the answer is **only live**, and there is no historical-specific equivalent at all.

### 2.12 Storage & archival (Flink → Parquet → Iceberg → Garage)

**Classification: IMPLEMENTED, candle-only — confirmed still true, re-verified against current
`flink-datalake/` contents (10 Java source files, read/enumerated in full).**

- `HistoricalArchiveEventPublisher` (`archive/`, `VERIFIED_IN_SOURCE`): publishes one
  `HistoricalArchiveRecord` per persisted historical candle to the Kafka topic named by
  `KafkaTopicProperties.historicalArchive()` (`marketdata.historical.archive` by convention —
  see `DataLakeArchiveJob`'s default). Fire-and-forget (`KafkaTemplate.send(...).whenComplete(...)`)
  — a publish failure never propagates into `BackfillWorker`'s chunk loop (explicit Javadoc
  mandate quoted in the class itself); on failure, the event is durably spooled to disk via
  `HistoricalArchiveSpooler.spool()` (JSONL append + `FileOutputStream.getFD().sync()` — a genuine
  fsync, not a buffered write) and later retried by `HistoricalArchiveSpoolReplayEngine`
  (scheduled every `spool-replay-interval-ms`, default 60000ms; only deletes a spool line after a
  **synchronous** `durableKafkaTemplate.send(...).get()` ack, never before).
- `HistoricalArchiveRecord` (`archive/HistoricalArchiveRecord.java`): a deliberately plain,
  versioned JSON schema (`schemaVersion`, `CURRENT_SCHEMA_VERSION = 1`) — canonical identity,
  provider + provider-token, full OHLCV+OI as `BigDecimal`/`long`, source job/chunk ids,
  `ingestedAt`, `sourceSystem = "S1-HISTORICAL-BACKFILL"`. No separate event type exists for live
  candles archived to the same pipeline — **confirmed candle-only**, no tick-level or
  order-book-level archive record exists anywhere in `historical/archive/` or `flink-datalake/`.
- `flink-datalake/src/main/java/com/marketdata/datalake/job/DataLakeArchiveJob.java` (class name
  confirmed, `VERIFIED_IN_SOURCE`, read in full): consumes the same Kafka topic, routes each
  record through `RecordRouter` (valid → main stream, invalid/malformed → `DlqEvent` side output to
  a separate DLQ Kafka topic), assigns event-time watermarks on `bucket_start_time` with a
  configurable bounded-out-of-orderness strategy, converts to Flink `Row`s via
  `ArchiveRecordRowConverter`, and writes via `FlinkSink.forRow(...).tableLoader(...).append()`
  (append-only, `upsert(false)`) into an Iceberg table loaded through
  `IcebergCatalogBootstrap`/`CatalogLoader` (JDBC-backed Iceberg catalog). Checkpointing is
  `EXACTLY_ONCE` with a bounded restart strategy (5 retries, 30s fixed delay) — a persistently
  failing job does not retry forever.
- `flink-datalake/src/main/java/com/marketdata/datalake/iceberg/HistoricalCandleIcebergSchema.java`
  (class/table name confirmed, `VERIFIED_IN_SOURCE`, full schema read): Iceberg table
  `historical.candles`, 20 fields, prices as `decimal(18,4)` (never floating point, per an explicit
  platform-wide convention cited in the class Javadoc), timestamps as `timestamp with zone`,
  `schema_version` carried through end-to-end.
- Storage sink beyond Iceberg (Garage/S3): not itself implemented in `flink-datalake/` Java code —
  Iceberg's `FlinkSink` + a JDBC catalog write Parquet files to whatever warehouse location the
  catalog config (`IcebergBootstrapConfig`) points at; this report did not find a Garage-specific
  Java class (consistent with Garage being an S3-compatible object store addressed purely via
  Iceberg's standard S3 `FileIO`, not a bespoke integration) — this is `INFERRED` from the Iceberg
  catalog/warehouse configuration pattern, not independently confirmed against a live Garage
  endpoint (no credentials/environment to do so).
- **Confirmed: candle-only, still true.** No tick-level, order-book, or depth data flows through
  this pipeline anywhere in the 10 `flink-datalake/` Java files read.

### 2.13 Job tracking — entity/table, states, cancel/pause

**Classification: IMPLEMENTED — definitively resolved (cancel: yes; pause: no, by design).**

- `historical_backfill_jobs` table (confirmed in §2.9) backs `BackfillJobProgress`
  (`model/BackfillJobProgress.java`) as the per-job entity, mapped by
  `JdbcHistoricalBackfillRepository.JOB_ROW_MAPPER`.
- States: `BackfillJobState` enum — `SUBMITTED`, `IN_PROGRESS`, `COMPLETED`, `PARTIALLY_FAILED`,
  `FAILED`, `CANCELLED` (`VERIFIED_IN_SOURCE`, exactly six values, unchanged from Phase 6).
  Typical transitions: `SUBMITTED` → (worker starts) `IN_PROGRESS` → one of `COMPLETED` /
  `PARTIALLY_FAILED` / `FAILED` / `CANCELLED`. `PARTIALLY_FAILED` jobs are resumable (§14);
  `COMPLETED`/`CANCELLED` are terminal (enforced by `cancelJob()`'s SQL `WHERE state NOT IN
  ('COMPLETED','CANCELLED')`, §2.13 below).
- **Cancellation: definitively confirmed IMPLEMENTED, resolving the documentation contradiction the
  task flagged.** `BackfillTaskCoordinator.cancelJob(UUID)`:
  ```java
  public boolean cancelJob(UUID jobId) {
      if (activeJobs.contains(jobId)) {
          cancellationRequested.add(jobId);
          return true;
      }
      return repository.cancelJob(jobId);
  }
  ```
  For a currently-executing job, cancellation is **cooperative**: the job id is added to a
  `ConcurrentHashMap.newKeySet()` that `BackfillWorker.run()`'s chunk loop checks
  (`cancellationRequested.getAsBoolean()`) **before each chunk** (not mid-chunk, no
  `Thread.interrupt()`, no partial-chunk corruption) and, if set, persists `CANCELLED` with
  `"Cancelled by operator"` instead of continuing. For an inactive job (e.g. `SUBMITTED` but not
  yet picked up, or `PARTIALLY_FAILED` and not currently resumed), cancellation is applied
  **directly and atomically** via `JdbcHistoricalBackfillRepository.cancelJob()`'s SQL
  (`UPDATE ... WHERE state NOT IN ('COMPLETED','CANCELLED')`, returning whether a row actually
  transitioned). Exposed at `POST /jobs/{jobId}/cancel`, returning 202 on success / 409 if already
  terminal (`HistoricalController.cancelJob()`). `TEST_VERIFIED`: `BackfillWorkerTest` (5 tests,
  0 failures in this pass's run) and `JdbcHistoricalBackfillRepositoryTest` (2 tests) both pass.
- **Pause: confirmed ABSENT, not merely undocumented.** No "PAUSED" state exists in
  `BackfillJobState`; no pause/resume-without-cancel endpoint exists in `HistoricalController`
  (only `/resume` which only operates on non-terminal jobs already in the DB, and `/cancel`); no
  code anywhere suspends a running `BackfillWorker` without terminating it. **Definitive answer to
  the task's named documentation contradiction: this repository supports cancel-then-resume
  (cancel a job, later resubmit/resume a *new or the same* job over the remaining range) but does
  not support a true pause/unpause of a single in-flight job instance.** Any prior project
  documentation claiming "pause" support should be read as describing the cancel+resume pattern,
  not a distinct pause primitive — there is no evidence of a separate pause mechanism anywhere in
  the current code.

### 2.14 Recovery after application restart

**Classification: IMPLEMENTED — automatic, not manual re-trigger.**

- `HistoricalBackfillHousekeepingScheduler` (`scheduler/`, `VERIFIED_IN_SOURCE`, read in full):
  - `@EventListener(ApplicationReadyEvent.class) resumeInterruptedJobs()` — runs once at startup,
    calling the same logic as the scheduled method below.
  - `@Scheduled(fixedDelayString = "${marketdata.historical.recovery-check-interval:60000}")
    resumeAvailableJobs()` — runs periodically (default 60s) thereafter.
  - Both guarded by `properties.historical().enabled() && historicalClient.isEntitlementActive()` —
    recovery is itself skipped if historical ingestion is disabled or the active provider isn't
    currently entitled (e.g. Dhan selected but misconfigured).
  - Calls `repository.findResumableJobs()` —
    `SELECT * FROM historical_backfill_jobs WHERE state IN ('SUBMITTED', 'IN_PROGRESS',
    'PARTIALLY_FAILED') ORDER BY created_at` — i.e. any job that was mid-flight (including one
    whose worker thread died with the JVM on restart, since `IN_PROGRESS` rows are never
    separately marked `FAILED` just because the process exited) is picked up automatically.
  - For each resumable job, calls `coordinator.resumeJob(job.jobId())`, which re-chunks the job's
    **original** `[startTime, endTime)` window (not just the unexecuted remainder — re-chunking is
    cheap/deterministic) and relies on `BackfillWorker`'s `findSuccessfulChunks`-based skip logic
    (§2.9) to avoid re-fetching already-completed chunks.
  - No manual operator action (API call) is required for this recovery path — it is **fully
    automatic** on every application restart, contradicting any documentation that might claim
    manual re-trigger is required. This is a direct, re-verified confirmation of
    `S1_PHASE_6_HISTORICAL_INGESTION.md`'s own architecture note ("`HistoricalBackfillHousekeepingScheduler`
    runs at startup and periodically to auto-resume incomplete jobs").

---

## 3. Could Dhan historical be safely activated today, as-is?

**Answer: No — not safely, for three independently sufficient reasons, each confirmed by direct
code reading in this pass (not merely restated from Phase 1/2):**

1. **Crash-on-activation risk at the default rate-limit value.** `DhanRequestRateLimiter`'s
   constructor divides by `requestsPerSecond` to compute `minimumSpacingNanos`
   (`(1_000_000_000L + requestsPerSecond - 1) / requestsPerSecond`). If an operator sets
   `marketdata.provider.historical-selection=dhan` and `provider.dhan.enabled=true` but forgets to
   also raise `DHAN_HISTORICAL_MAX_REQUESTS_PER_SECOND` above its default `0`, the
   `DhanHistoricalClient` bean's construction (which eagerly constructs
   `new DhanRequestRateLimiter(properties)` in its own constructor) throws
   `ArithmeticException: / by zero` **at Spring context startup**, failing the whole application
   to start — not a soft, inert "disabled" state as the three-flag framing in Phase 1/2 implies,
   but an outright boot failure if only two of the three gates are flipped. This is a concrete new
   finding from this pass, not previously documented at this level of precision.
2. **Structural expired-contract blindness, even once correctly configured.** Even with rate
   limiting correctly configured, activating Dhan historical would work correctly **only** for
   currently-live (non-expired) equities/indices/futures/options, because (a) the instrument
   mapping sync only ever captures the live scrip master (§2.5) and (b) `fetchCandles()`
   additionally and unconditionally refuses any CE/PE/FUT request whose expiry has passed (§2.4).
   Any downstream consumer or scheduled job that expects to backfill an **already-expired**
   option/future (a common historical-backfill use case, e.g. reconstructing a past weekly
   expiry's price history) would silently or explicitly fail for every such instrument — this is
   not a cosmetic gap, it removes an entire, commonly-needed category of historical data from
   Dhan's served capability in this repository, independent of what Dhan's backend would do if
   asked directly.
3. **Interval coverage narrower than the repo's own domain model.** `THREE_MINUTE`, `TEN_MINUTE`,
   and `THIRTY_MINUTE` — three of the eight `HistoricalInterval` values the rest of the platform
   (candle aggregation, `TimeFrame` mapping) treats as first-class — are unreachable via Dhan and
   throw `HistoricalClientException` if requested, a correctness surprise for any caller that
   assumes provider-parity across the generic `HistoricalMarketDataProvider` interface.

None of these three issues is masked or silently worked around by other code; all three are
directly observable, deterministic consequences of reading the current source, not live-API
behavior that would need credentials to discover. **Conditional path to safe activation:** (a) set
`max-requests-per-second` to a nonzero value (1-5 per the validated range) whenever
`historical-selection=dhan` is set — ideally enforced by a cross-field validator rather than relying
on operator discipline; (b) build a daily/periodic archival job that captures Dhan's scrip master
*before* each contract's expiry (not present today); (c) accept, or explicitly scope out, that
`THREE_MINUTE`/`TEN_MINUTE`/`THIRTY_MINUTE` backfills will never be served by Dhan.

---

## 4. Summary classification table

| # | Item | Classification |
|---|---|---|
| 1 | Historical API implementations (Kite, Dhan) | IMPLEMENTED |
| 2 | Supported intervals | IMPLEMENTED (Kite, 8/8) / PARTIALLY IMPLEMENTED (Dhan, 5/8; Dhan's own 25-min value unsupported by the domain enum) |
| 3 | 90-day intraday lookback constant | IMPLEMENTED (repo-side); `DOCUMENTED_NOT_LIVE_VERIFIED` as an actual Dhan requirement |
| 4 | Expired-contract guard | IMPLEMENTED |
| 5 | Instrument-master lifecycle / security IDs | PARTIALLY IMPLEMENTED (live sync solid; no historical archive of dropped rows) |
| 6 | Date/timezone semantics | IMPLEMENTED (Dhan self-contained; Kite depends on JVM default zone matching IST) |
| 7 | Rate limits & retry | IMPLEMENTED (token bucket + semaphore; Dhan has a zero-rate startup-crash edge case) |
| 8 | Pagination/chunking | IMPLEMENTED (two layers: 60-day coordinator + 90-day Dhan-internal) |
| 9 | Checkpoints & idempotency | IMPLEMENTED (SQL chunk-audit table as checkpoint; no `recovery.checkpoint` package exists) |
| 10 | Partial failures / duplicates / gaps | IMPLEMENTED (gap detection is log-only, not a persisted table — PARTIALLY IMPLEMENTED for structured gap tracking) |
| 11 | Historical corrections | COMPLETELY ABSENT for historical candles (correction engine is live-tick-only by construction) |
| 12 | Storage & archival (Flink/Iceberg/Garage) | IMPLEMENTED, candle-only |
| 13 | Job tracking entity/states/cancel/pause | IMPLEMENTED (cancel: yes, cooperative + atomic); pause as a distinct primitive: ABSENT |
| 14 | Recovery after restart | IMPLEMENTED (fully automatic, no manual re-trigger) |

---

## 5. Test evidence (this pass)

`mvnw -q -o "-Dtest=com.marketdata.historical.**" test`, run 2026-11-21, surefire reports read directly:

| Test class | Tests | Failures/Errors |
|---|---|---|
| `HistoricalArchiveEventPublisherTest` | 8 | 0 |
| `HistoricalArchiveSpoolerTest` | 2 | 0 |
| `HistoricalArchiveSpoolReplayEngineTest` | 3 | 0 |
| `BackfillWorkerTest` | 5 | 0 |
| `MultiInstrumentBackfillEngineTest` | 2 | 0 |
| `HistoricalDateChunkerTest` | 1 | 0 |
| `KiteHistoricalClientImplTest` | 2 | 0 |
| `DhanHistoricalClientTest` | 20 | 0 |
| `HistoricalCandleRecordTest` | 1 | 0 |
| `JdbcHistoricalBackfillRepositoryTest` | 2 | 0 |
| `HistoricalDataServiceImplTest` | 3 | 0 |
| **Total** | **49** | **0** |

All `TEST_VERIFIED` claims above are backed by this run. No live-provider test exists or could
exist in this environment (`BLOCKED`, same constraint as every prior phase).

---

## 6. Known dead code / inconsistencies carried forward

- `historical/model/HistoricalFetchRequest.java` — still an empty, zero-reference stub class
  (`public class HistoricalFetchRequest {}`), confirmed unchanged and unreferenced anywhere in
  `src/main/java`/`src/test/java` in this pass. Carried forward from Phase 6, not fixed here (read-only
  mandate; not a bug introduced or touched by this investigation).
- `com.marketdata.recovery.checkpoint.*` named in the task prompt does not exist in this repository
  (§2.9) — any assumption that backfill jobs reuse a shared live-ingestion checkpoint package is
  incorrect for the current codebase; historical backfill checkpointing is self-contained in
  `historical_chunk_executions`/`historical_backfill_jobs`.
