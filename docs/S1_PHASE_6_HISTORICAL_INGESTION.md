# Phase 6 — Historical Market Data Ingestion and Backfill

Status: A substantially mature historical-ingestion subsystem already existed in the
repository from earlier work in this engagement. Phase 6 consisted primarily of
independent verification of that subsystem against the mandate, followed by targeted,
surgical closure of three concrete gaps: **job cancellation**, **reconciliation
reporting**, and **session-calendar-aware missing-interval detection**. No historical
client, chunking, validation, or persistence logic was rewritten. **Real backfill
acceptance against a live, authorized Kite or Dhan historical API is explicitly
BLOCKED** — no live credentials/sandbox access exist in this environment (the same
constraint documented in Phases 2 and 5).

## 1. Architecture (confirmed, unchanged)

Historical ingestion is architecturally independent of the live WebSocket pipeline:

- Live ingestion: `connectivity/*` → Rust sidecar → Kafka (Phases 2–5).
- Historical ingestion: `historical/*` → provider REST client → chunked backfill
  workers → TimescaleDB (`historical_candles`) — a separate code path, separate
  thread pools, no shared mutable state with live ingestion.

Both pipelines share:

- **Canonical instrument identity** (`InstrumentMasterService` / canonical instrument
  ID) — historical records are keyed the same way as live ticks/candles.
- **`HistoricalCandleRecord`** as the common candle representation, independent of
  which provider produced it.

```
HistoricalController (REST API)
        │
        ▼
HistoricalDataServiceImpl ──────────────┐
        │                               │
        ▼                               ▼
MultiInstrumentBackfillEngine   JdbcHistoricalBackfillRepository
 (job discovery/submission)      (jobs, chunk audit, cancel, upsert)
        │
        ▼
BackfillTaskCoordinator (dedicated ExecutorService, semaphore backpressure,
                          resume-from-checkpoint, cooperative cancellation)
        │
        ▼
BackfillWorker (per-job chunk loop: fetch → validate → persist → audit)
        │               │
        ▼               ▼
HistoricalDateChunker   HistoricalMarketDataProvider (Kite xor Dhan, selected by
 / DateWindowValidator   marketdata.provider.historical-selection)
                                │
                    ┌───────────┴────────────┐
                    ▼                         ▼
        KiteHistoricalClientImpl      DhanHistoricalClient
        (HistoricalRateLimiter)       (DhanRequestRateLimiter)
```

`HistoricalBackfillHousekeepingScheduler` runs at startup and periodically to
auto-resume incomplete jobs.

## 2. Component inventory and classification

| Component | Classification | Evidence |
|---|---|---|
| `HistoricalMarketDataProvider` generic contract | IMPLEMENTED AND VERIFIED | Interface in `historical/client/`; replaces former Kite-named `KiteHistoricalClient` interface (corrected earlier this session — same interface was wrongly implemented by Dhan too). Both `KiteHistoricalClientImpl` and `DhanHistoricalClient` implement it, gated by `@ConditionalOnProperty(marketdata.provider.historical-selection)`. |
| `KiteHistoricalClientImpl` | IMPLEMENTED AND VERIFIED | Real REST client with pagination, `HistoricalRateLimiter`, retry, response validation. `KiteHistoricalClientImplTest` (2 tests) pass. |
| `DhanHistoricalClient` | IMPLEMENTED AND VERIFIED | Real REST client with `DhanRequestRateLimiter`, retry, provider-specific error handling. `DhanHistoricalClientTest` (20 tests) pass. |
| `HistoricalDateChunker` / `DateWindowValidator` | IMPLEMENTED AND VERIFIED | Date-range splitting/validation; `HistoricalDateChunkerTest` passes. |
| `BackfillTaskCoordinator` | IMPLEMENTED AND VERIFIED | Dedicated `ExecutorService` sized from `historical.backfill.maxConcurrentRequests` (fully isolated from live ingestion thread pools), semaphore-bounded concurrency, `findSuccessfulChunks`-based resume, **cancellation (new this phase)**. |
| `BackfillWorker` | IMPLEMENTED AND VERIFIED | Chunked fetch/validate/persist loop, retry with backoff, OHLC/duplicate/ordering validation via `HistoricalCandleRecord`'s canonical constructor, partial-failure handling, **cancellation + calendar-aware gap detection (new this phase)**. `BackfillWorkerTest` (3 tests) pass. |
| `JdbcHistoricalBackfillRepository` | IMPLEMENTED AND VERIFIED | Job/chunk audit persistence, LIVE-vs-HISTORICAL upsert precedence, **`cancelJob` atomic SQL transition (new this phase)**. `JdbcHistoricalBackfillRepositoryTest` (2 tests) pass. |
| `MultiInstrumentBackfillEngine` | IMPLEMENTED AND VERIFIED | Job discovery/submission across instrument sets; `MultiInstrumentBackfillEngineTest` (2 tests) pass. |
| `HistoricalBackfillHousekeepingScheduler` | IMPLEMENTED AND VERIFIED | Startup + periodic auto-resume of incomplete jobs. |
| `HistoricalController` REST API | IMPLEMENTED AND VERIFIED | discover/trigger/status/resume/failures/coverage/candles, plus **`POST /jobs/{id}/cancel` and `GET /jobs/{id}/reconciliation` (new this phase)**. |
| Job cancellation | IMPLEMENTED AND VERIFIED (new) | `BackfillJobState.CANCELLED` previously unreachable; now set cooperatively (`BackfillWorker` checks before each chunk) or directly (inactive jobs, atomic SQL). Tests: `JdbcHistoricalBackfillRepositoryTest`, `BackfillWorkerTest`, `HistoricalDataServiceImplTest`. |
| Reconciliation reporting | IMPLEMENTED AND VERIFIED (new) | `BackfillAuditRecord` (was an empty, unused stub) now populated: requested/succeeded/failed/pending chunk counts, candles persisted, rejected-chunk list with reasons, derived purely from existing `findJobById` + `findFailedChunks` — no new tables. Test: `HistoricalDataServiceImplTest`. |
| Session-calendar-aware gap detection | IMPLEMENTED AND VERIFIED (new) | `BackfillWorker.isUnexplainedGap()` now consults the existing `TradingDayCalculator` (segment `NSE_FNO`/`NSE_EQUITY` by `job.derivative()`) before logging a missing-candle warning; falls back to prior always-warn behavior if no calculator is wired (legacy-test compatibility preserved). |
| Data validation (OHLC, negative volume/OI) | IMPLEMENTED AND VERIFIED (pre-existing) | `HistoricalCandleRecord`'s compact canonical constructor rejects invalid OHLC/negative volume/OI for **every** provider and every construction site — a single enforcement point, not duplicated per-provider logic. |
| Duplicate-candle handling | IMPLEMENTED AND VERIFIED (pre-existing) | Upsert with LIVE-vs-HISTORICAL precedence in `JdbcHistoricalBackfillRepository`; duplicate-timestamp detection in `BackfillWorker.validateChunk`. |
| Resource isolation from live ingestion | IMPLEMENTED AND VERIFIED (pre-existing) | `BackfillTaskCoordinator`'s executor pool is dedicated and separately sized; no shared thread pool, queue, or lock with live WebSocket/ingestion code. |
| Provider-specific rate limiting | IMPLEMENTED AND VERIFIED (pre-existing) | `HistoricalRateLimiter` (Kite-only) and `DhanRequestRateLimiter` (Dhan-only) are correctly isolated — verified each is injected into exactly one client, not shared. |
| `HistoricalFetchRequest` stub | NOT IMPLEMENTED (pre-existing, unused) | Empty class, zero references anywhere in the codebase (verified via grep). Left untouched per "do not fix unrelated pre-existing issues" — flagged here as a known minor dead-code defect for future cleanup. |
| Concurrent multi-provider historical backfill | NOT IMPLEMENTED (by design, pre-existing) | Only one historical provider bean is active at a time, selected via `marketdata.provider.historical-selection` (`kite` default, or `dhan`). Not required by the Phase 6 mandate; documented as an existing architectural constraint, not a gap. |
| Real authorized backfill (Kite or Dhan) | BLOCKED BY EXTERNAL DEPENDENCY | No live Kite/Dhan credentials or sandbox access configured in this environment. Full-suite tests exercise the exact credential-rejection code paths (`KiteAuthService` missing token, Dhan access-token/client-id absent) as expected negative-path coverage, not real-feed verification. |

## 3. Gaps closed this phase — design detail

### 3.1 Job cancellation
- `HistoricalBackfillRepository.cancelJob(UUID)` — atomic
  `UPDATE ... WHERE state NOT IN ('COMPLETED','CANCELLED')`, returns whether a
  transition actually occurred (false if already terminal or unknown job).
- `BackfillTaskCoordinator.cancelJob(UUID)` — for jobs currently executing, adds the
  job id to a `ConcurrentHashMap.newKeySet()` consulted cooperatively by the running
  `BackfillWorker` between chunks (no `Thread.interrupt()`, no partial-chunk
  corruption); for jobs not currently running, cancels directly via the repository.
- `BackfillWorker` now takes a `BooleanSupplier cancellationRequested` (new 8-arg
  constructor; old 6-arg constructor preserved, delegating with a no-op `() -> false`
  default, so no existing call site or test needed to change). The chunk loop checks
  it before each chunk and persists `CANCELLED` instead of continuing or computing a
  normal terminal state.
- `HistoricalDataServiceImpl.cancelBackfillJob` throws `HistoricalJobNotFoundException`
  for an unknown job id; `HistoricalController` maps this to 404/409 as appropriate via
  `POST /jobs/{jobId}/cancel`.

### 3.2 Reconciliation reporting
- `BackfillAuditRecord` (previously an empty, unused stub class) is now a populated
  record: `jobId`, `instrumentToken`, `totalChunksRequested`, `chunksSucceeded`,
  `chunksFailed`, `chunksPending`, `candlesPersisted`, `state`, `rejectedChunks`
  (each with failure reason).
- `HistoricalDataServiceImpl.getReconciliation(UUID)` derives this purely from
  existing `findJobById` + `findFailedChunks` repository methods — **no new SQL or
  schema change was needed**. `pendingChunks = max(total - succeeded - failed, 0)`.
- Exposed via `GET /jobs/{jobId}/reconciliation`.
- This satisfies "compare requested, received, validated and archived records" and
  "keep rejected and incomplete records traceable" without introducing a parallel
  bookkeeping mechanism that could drift from the authoritative job/chunk tables.

### 3.3 Session-calendar-aware missing-interval detection
- Previously, `BackfillWorker.validateChunk` logged a "potential missing candles"
  warning using pure duration arithmetic (candle count vs. elapsed time), which would
  false-positive on every weekend and market holiday.
- `TradingDayCalculator` (pre-existing, built for live-ingestion gap recovery) is now
  injected into `BackfillTaskCoordinator` and threaded into `BackfillWorker`. A new
  `isUnexplainedGap(Instant)` helper consults `tradingDayCalculator.isTradingDay(date,
  segment)` — segment resolved as `NSE_FNO` for derivatives, `NSE_EQUITY` otherwise —
  before warning. If no calculator is wired (legacy 6-arg constructor path), the old
  always-warn behavior is preserved for backward compatibility with existing tests.
- Verified safe to add as a new required `BackfillTaskCoordinator` constructor
  parameter: grepped the test suite and confirmed no test directly constructs
  `BackfillTaskCoordinator`.

## 4. Tests executed and results

### Historical package (targeted)
```
mvnw -Dtest=com.marketdata.historical.** test
```
Result: **8 test classes, 34 tests, 0 failures, 0 errors.**

| Test class | Tests |
|---|---|
| `BackfillWorkerTest` | 3 |
| `MultiInstrumentBackfillEngineTest` | 2 |
| `HistoricalDateChunkerTest` | 1 |
| `KiteHistoricalClientImplTest` | 2 |
| `DhanHistoricalClientTest` | 20 |
| `HistoricalCandleRecordTest` | 1 |
| `JdbcHistoricalBackfillRepositoryTest` | 2 |
| `HistoricalDataServiceImplTest` (new) | 3 |

### Full project suite (regression check)
```
mvnw -o test
```
Result: **BUILD SUCCESS, 316 tests, 0 failures, 0 errors, 3 skipped.** Aggregated from
every `target/surefire-reports/*.txt` across the project, not console log inspection.
Numerous ERROR-level log lines appear in the console output — these are expected
output from intentional negative-path/failure-injection tests in unrelated modules
(Dhan/Angel One auth-rejection, Kite auth-missing, ingestion decode-failure isolation,
spool/DLQ fail-stop, schema-incompatibility, gap-recovery failure, subscription
dispatch failure) and are not test failures. No regressions were introduced by this
phase's changes.

### Runtime / live acceptance
**BLOCKED.** No Kite or Dhan live credentials or sandbox access are configured in this
environment. A real backfill run, checkpoint-resume against a live job, real
rate-limit back-off, and real-provider output reconciliation cannot be demonstrated
here. The exact blockers are the same credential gaps already evidenced by existing
test coverage of the rejection paths (`KiteAuthService` with no valid token; Dhan
client with no access token/client id configured).

## 5. Acceptance criteria

| Criterion | Status |
|---|---|
| Historical acquisition independent of live WebSocket pipeline | PASS — separate code path, separate executor pool, no shared mutable state |
| Shared canonical instrument identity and compatible event schema | PASS — `HistoricalCandleRecord` + canonical instrument ID used by both pipelines |
| Historical ingestion never blocks live acquisition | PASS — dedicated `ExecutorService`, verified no shared thread pool/lock |
| Provider historical adapters (Kite, Dhan) implemented | PASS — both real, documented, tested |
| Backfill job creation/scheduling/date-range+instrument batching | PASS — pre-existing, verified |
| Retry / resume from checkpoint | PASS — pre-existing `findSuccessfulChunks`-based resume, verified |
| Job status / progress tracking | PASS — pre-existing `HistoricalController` status endpoints |
| **Job cancellation** | PASS — newly implemented and tested this phase |
| Rate-limit handling | PASS — pre-existing, provider-isolated (`HistoricalRateLimiter`, `DhanRequestRateLimiter`) |
| Partial-failure reporting | PASS — pre-existing chunk-level failure tracking, now also surfaced via reconciliation report |
| Duplicate-candle / invalid-OHLC / negative-volume validation | PASS — pre-existing, enforced once in `HistoricalCandleRecord`'s canonical constructor |
| Timestamp consistency / instrument mapping / expiry validity | PASS — pre-existing `DateWindowValidator`/`BackfillWorker.validateChunk` |
| **Session-calendar-aware missing-interval detection** | PASS — newly implemented this phase |
| **Reconciliation of requested/received/validated/archived, traceable rejects** | PASS — newly implemented this phase |
| Resource isolation (separate worker pools/concurrency from live) | PASS — pre-existing, verified |
| Live priority over historical | PASS — fully separate resource pools; historical cannot starve live resources structurally |
| Real authorized historical backfill demonstrated end-to-end | **BLOCKED — no live credentials/sandbox in this environment** |
| Checkpoint resume / rate limiting / duplicate handling / reconciliation verified against a **real** provider | **BLOCKED — same reason** |

## 6. Known pre-existing defects carried forward (not introduced, not fixed)

- `HistoricalFetchRequest` remains an empty, unreferenced stub class. Zero call sites
  anywhere in the codebase. Safe to delete in a future cleanup pass; left untouched
  per the "do not fix unrelated pre-existing issues" rule.
- Only one historical provider is active at a time platform-wide
  (`marketdata.provider.historical-selection` = `kite` or `dhan`), not concurrent
  multi-provider historical backfill. This is an existing, intentional architecture
  decision and is not required by the Phase 6 mandate.

## 7. Files changed this phase

- `historical/model/BackfillAuditRecord.java` — stub → populated reconciliation record.
- `historical/repository/HistoricalBackfillRepository.java` /
  `JdbcHistoricalBackfillRepository.java` — added `cancelJob`.
- `historical/backfill/BackfillWorker.java` — cancellation check, calendar-aware gap
  detection, new 8-arg constructor (6-arg preserved).
- `historical/backfill/BackfillTaskCoordinator.java` — `cancelJob`, `TradingDayCalculator`
  dependency, cancellation-set cleanup.
- `historical/service/HistoricalDataService.java` /
  `HistoricalDataServiceImpl.java` — `cancelBackfillJob`, `getReconciliation`.
- `historical/controller/HistoricalController.java` — `POST /jobs/{id}/cancel`,
  `GET /jobs/{id}/reconciliation`.
- Tests: `JdbcHistoricalBackfillRepositoryTest`, `BackfillWorkerTest` (one new test
  each), new `HistoricalDataServiceImplTest` (3 tests).

## 8. Build/test commands

```
# Compile
.\mvnw.cmd -q -o compile

# Historical package only
.\mvnw.cmd -o "-Dtest=com.marketdata.historical.**" test

# Full regression suite
.\mvnw.cmd -q -o test
```

---
**STOP after Phase 6, per instruction. Awaiting explicit approval before Phase 7.**
