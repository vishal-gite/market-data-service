# Phase 5.2 — Data Consistency & Orchestration Corrections (Final)

Status: **CORRECTION PASS over the Phase 5.2 preflight.** Supersedes any statement in that preflight
(and in `FLINK_EXECUTION_AND_RECOVERY.md` / `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` / `DATASET_VERSIONING_AND_LINEAGE.md`)
that claimed or implied single-transaction atomicity across PostgreSQL and Iceberg, two-sequential-commits-as-atomic
replacement, or that live-tick corrections currently reach Iceberg. This document does not implement code; it corrects
the design those documents must follow in Phase 5.2.

ANALYSIS ONLY. No production code, migration, Kafka, Flink or Docker Compose file was modified to produce this document.

---

## 0. New confirmed fact that changes the premise of this entire phase

**`HistoricalArchiveEventPublisher.publishCandle` — the only producer onto the Kafka topic
(`marketdata.historical.archive`) that `DataLakeArchiveJob` consumes — is called exclusively from
`BackfillWorker.java:305`.** Verified by an exhaustive repo-wide search for `.publishCandle(` call sites: every
call site is either `BackfillWorker.java:305` (production) or `HistoricalArchiveEventPublisherTest.java` /
`BackfillWorkerTest.java` (tests). **No call site exists in the live tick-ingestion path, the
`MultiTimeFrameAggregator`, or `CandleCorrectionEngine`.**

Consequence, confirmed by code inspection (`CandleCorrectionEngine.java:39-100`): a correction only ever calls
`candleRepository.saveCorrection(record)` + `candleRepository.upsert(corrected)` (TimescaleDB) and publishes
`CandleCorrectionRecord` to Spring's in-process event bus (consumed by `CandleCorrectionPublishingListener` →
Kafka topic `marketdata.candles.corrected`, confirmed already in `CURRENT_STATE_VALIDATED.md` §2). **It never
calls `HistoricalArchiveEventPublisher`.**

**Therefore: today, Iceberg's `historical.candles` table contains only backfill-sourced candles. Live-ingested,
corrected candles are never archived to Iceberg at all.** The `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` Part 2
workflow ("a correction event arrives, mark the partition stale, equality-delete + re-append the corrected rows
in Iceberg") presumes an Iceberg row exists to delete. For live-path corrections, **no such row exists today**,
so there is nothing to reconcile in Iceberg for that case.

This is not a contradiction invented by over-caution — it is a direct, reproducible result of following the only
call graph that reaches the archive topic. It must be resolved as an explicit owner decision (§8) before the
correction-reconciliation half of Phase 5.2/5.3 can be implemented meaningfully. The *duplicate-candle-version*
problem that genuinely exists in Iceberg today has a different, narrower cause (§3).

---

## 1. Cross-system transaction correctness — corrected

**Claim rejected.** PostgreSQL and the Iceberg `JdbcCatalog` are two independent commit protocols. Iceberg's
`JdbcCatalog` does perform its *own* commit via a conditional `UPDATE` on its catalog table inside the same
Postgres instance (`ICEBERG_JDBC_URI: jdbc:postgresql://postgres:5432/iceberg_catalog`, `docker-compose.yml:212`)
— but that is a **separate database** (`iceberg_catalog`) from the application database the Spring app writes
`dataset_processing_jobs`/`research_dataset_constituents` into. There is no XA/2PC coordinator, no shared
connection, and no distributed-transaction library (e.g. Atomikos/Narayana) anywhere in `pom.xml` or
`flink-datalake/pom.xml`. **A single atomic transaction spanning both systems does not exist and must not be
claimed.**

### Corrected protocol — staged output + Postgres state machine with explicit recovery

Adopt a **two-phase, idempotent, independently-recoverable** protocol instead of claiming atomicity:

1. **Iceberg phase (external, its own atomic unit):** the Flink job commits its Iceberg changes for one job run
   as **one Iceberg snapshot** (see §2 for why it must be one commit, not two). This snapshot commit is Iceberg's
   own atomic boundary — either the whole snapshot is visible or none of it is. This is the only atomicity
   guarantee that genuinely exists.
2. **Postgres phase (separate, its own atomic unit):** after the Iceberg snapshot commit returns success, the
   Flink job (or the polling scheduler acting on its behalf) writes `research_dataset_constituents` rows plus
   `dataset_processing_jobs.status = COMPLETED` **in one Postgres transaction**, including the committed
   Iceberg **snapshot id** as a new lineage field (`produced_iceberg_snapshot_id`, not yet a column — see §8
   migration note) so completion is traceable to an exact, verifiable Iceberg state.
3. **The job is never marked `COMPLETED` by Postgres alone without recording which Iceberg snapshot it
   corresponds to.** This lets a later audit or the scheduler itself verify, by calling
   `table.snapshot(snapshotId)`, that the claimed output genuinely exists — closing the "Postgres records success
   but output is unavailable" gap below.

### Required recovery behavior per failure mode

| Failure | Detectable how | Recovery action |
|---|---|---|
| Iceberg commit succeeds, Postgres completion fails/crashes before commit | `dataset_processing_jobs` row remains `RUNNING` (never flips to `COMPLETED`); a stray Iceberg snapshot exists with no corresponding lineage row | Scheduler retry re-submits the **same idempotency key**. The retried job must detect the existing orphan snapshot is **not loaded into completion state** (because Postgres never recorded it) and must not assume it is valid without re-verifying input hasn't changed; cheapest safe approach: **always produce a fresh snapshot on retry** and let the orphan snapshot be reclaimed later by `ExpireSnapshots` (already a planned compaction-job extension, §5.3 of the roadmap). No duplicate *query-visible* rows result, because a client query always reads the Iceberg **table's current/latest snapshot pointer**, not every historical snapshot — the orphan snapshot, once superseded, is simply never read. |
| Iceberg write partially fails (e.g. some data files commit, writer job crashes mid-graph before the final Iceberg `commit()` call) | No Iceberg snapshot is ever produced for a `commit()` that never returns — Iceberg's own commit protocol (a conditional/optimistic `UPDATE` on the catalog's metadata-location column) means a partially-written set of Parquet files with no successful `commit()` is **not visible to any reader**, by design | No special handling needed beyond: orphaned, uncommitted Parquet data files must be garbage-collected eventually (standard Iceberg orphan-file cleanup, not new to this phase) — flagged as an operational task, not a correctness bug. |
| Flink job crashes **after** Iceberg commit returns success but before the job process does anything else (e.g. before notifying the scheduler) | Iceberg snapshot is real and visible; `dataset_processing_jobs` is still `RUNNING` | Scheduler's REST poll of `/jobs/{jobid}` reports the Flink job as finished (success or failure code). If Flink reports success but Postgres is still `RUNNING`, scheduler must **not** blindly mark `COMPLETED` — it must verify a snapshot was actually produced for this run (e.g. by comparing the table's current snapshot timestamp against job-start time, or by having the job emit the snapshot id to a well-known sidecar location before declaring success) and only then writes the Postgres completion row. If it cannot verify, treat as failed and retry. |
| Postgres records `COMPLETED` but the referenced Iceberg snapshot is no longer the table's current snapshot (e.g. concurrently superseded by another commit) or was expired | `produced_iceberg_snapshot_id` no longer resolves via `table.snapshot(id)`, or resolves but is not an ancestor of current | This is a genuine bug state if it occurs (should never happen under the single-writer-per-partition claim discipline in §4) — must be alertable, not silently tolerated. Not expected in normal operation because generation-claim discipline (§4) prevents two jobs from writing the same scope concurrently. |
| Scheduler restarts and retries the same processing job | `dataset_processing_jobs` has a unique `idempotency_key` (already enforced, Phase 5.1) | `DatasetProcessingJobService.startOrResume` (existing, `DatasetProcessingJobService.java:26-33`) already implements exactly this: `RUNNING`/`COMPLETED` existing rows are returned unchanged (no duplicate work), `FAILED` rows are reset to `RUNNING` for retry. **This part is already correct and reusable as-is — no change needed for the Postgres side of resume.** |

### When output becomes visible, and when the job may become `COMPLETED`

- **Output is visible to any Iceberg reader the instant the Iceberg `commit()` call returns success** (standard
  Iceberg visibility: readers always see the table's current snapshot). This happens **before** anything is
  written to Postgres.
- **The job may be marked `COMPLETED` in Postgres only after**: (a) the Iceberg commit succeeded, AND (b) the
  resulting snapshot id has been durably recorded in the same Postgres transaction that writes
  `research_dataset_constituents` and flips `dataset_processing_jobs.status`. This is the existing
  lineage-before-completion rule (`DATASET_VERSIONING_AND_LINEAGE.md` §6), **extended** to additionally carry the
  Iceberg snapshot id as verifiable evidence, not just a logical claim.
- Between (a) and (b), there is an unavoidable window where Iceberg has new data but Postgres has not yet
  recorded it as a dataset revision's constituent. This is **safe, not a correctness violation**, because nothing
  in the research-dataset query path (Batch 5.5, D1) reads directly from raw Iceberg snapshots without first
  consulting `research_dataset_constituents`/`research_dataset_revisions` — a revision is only "real" to a
  consumer once published, and publication only happens after (b).

---

## 2. Iceberg replacement semantics — corrected

**Finding: two sequential Iceberg commits (equality-delete commit, then append commit) are explicitly rejected
as "atomic."** They are two independent snapshots. A reader querying between the two commits sees a table with
the old rows deleted and the new rows **not yet present** — a real, user-visible correctness gap (temporary
data loss), not merely a recovery-window curiosity. The original `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §2.3
already flagged this risk under "failure recovery" but mischaracterized it as acceptable since snapshots are
"atomic and ordered" — true per-snapshot, false across the two snapshots as a pair.

### Corrected mechanism: single-snapshot row delta

Iceberg's Java core API (`org.apache.iceberg.Transaction` / `org.apache.iceberg.RowDelta`, part of `iceberg-core`,
already a transitive dependency of `iceberg-flink-runtime-1.20` per `flink-datalake/pom.xml`, version `1.12.0`)
supports committing **equality deletes and new data files in one atomic snapshot**:

```java
Transaction tx = table.newTransaction();
tx.newRowDelta()
    .addDeletes(equalityDeleteFile)   // DeleteFile built with equality field ids
    .addRows(newDataFile)             // the corrected/derived rows
    .validateNoConflictingDataFiles() // optimistic-concurrency guard, see "commit conflict handling" below
    .commit();
tx.commitTransaction();
```

This produces **exactly one new snapshot** that both removes the superseded rows and adds the replacements —
there is no reader-visible window with missing data. This replaces the "two sequential commits" design in
`TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §2.3, which **must not be implemented as originally written**.

Using `RowDelta` this way does **not** require the table schema to declare identifier/equality fields globally
(`Schema.identifierFieldIds`) — that mechanism is only needed by Iceberg's higher-level "upsert" convenience
writers (e.g. the one `FlinkSink.forRow(...).upsert(true)` would use automatically). Building the `DeleteFile`
directly via `GenericAppenderFactory`/`FileWriterFactory` with an explicit equality-field-id list achieves the
same correctness without touching `HistoricalCandleIcebergSchema` or the production streaming job's schema
contract — satisfying the constraint against unnecessary schema changes to already-completed work.

### Partition replacement vs. candle-level update

**Resolved: this must be a candle-level (row-level) replacement, not a partition replacement.** The existing
Iceberg partition spec is **day-only on `bucket_start_time`** (`IcebergCatalogBootstrap.java:98-103`) and is
shared by **every instrument and every timeframe** archived for that calendar day. Using `ReplacePartitions`
(Iceberg's partition-overwrite operation, the INSERT-OVERWRITE-equivalent) to "fix" one instrument's one
timeframe for one day would silently delete and require full rewrite of **every other instrument's and every
other timeframe's rows for that same day-partition** — an unacceptable blast radius. `ReplacePartitions` is
therefore **explicitly rejected** for this use case. Row-level `RowDelta` (above) is the only safe mechanism
given the current (day-only) partition spec.

### Is the equality-delete key sufficient? — **No, as literally proposed. Corrected key below.**

The `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §2.1/§2.3 equality-delete key is `(instrument_token, trading_date,
timeframe)` — copied directly from the Postgres `stale_candle_partitions` primary key
(`V23__stale_candle_partitions.sql:26-38`). Checked against the actual Iceberg schema
(`HistoricalCandleIcebergSchema.java:24-42`), **two of those three columns do not exist as Iceberg columns**:

- `trading_date` — **not a column in `historical.candles` at all.** The table only has `bucket_start_time`
  (`TimestampType.withZone()`, field 9) and `bucket_end_time` (field 10). A trading date must be derived from
  `bucket_start_time` using the IST session calendar (the same session-anchoring logic §6 needs anyway) — it
  cannot be used directly as an equality-delete predicate column.
- `instrument_token` — ambiguous between two different Iceberg columns: `provider_instrument_token`
  (`LongType`, field 4, the raw numeric broker token — confirmed this is what `CandleCorrectionEngine`'s
  `tick.instrumentToken()` and `stale_candle_partitions.instrument_token` both actually mean, a **provider**
  token, not `canonical_instrument_id`) vs. `canonical_instrument_id` (`StringType`, field 2). Using the wrong
  one risks either missing rows (if canonical identity was re-resolved differently between archive time and
  reprocessing time — the exact G11 "as of now vs. as of bucketStartTime" inconsistency already flagged in
  `CURRENT_STATE_VALIDATED.md` §3) or over-deleting across providers that happen to share a numeric token space.

**Corrected equality-delete key:** `(provider_instrument_token, candle_interval, bucket_start_time)` scoped
additionally by a **derived `[session_start, session_end)` time range filter** for the target trading date
(computed from the session-calendar module, not stored as a column), i.e.:
```
DELETE WHERE provider_instrument_token = :token
  AND candle_interval = :timeframe
  AND bucket_start_time >= :sessionStartUtc
  AND bucket_start_time <  :sessionEndUtc
```
This is a true row-level identity (one row per physical candle) rather than a day-level identity, which is
strictly *more* precise than the original proposal and correctly scoped to what Iceberg actually stores. It also
sidesteps the provider-vs-canonical ambiguity by keying on the same provider-token field the correction engine
itself already uses.

### Concurrent writer behavior / commit conflict handling

Iceberg's optimistic concurrency model: a `RowDelta` commit calls `validateNoConflictingDataFiles()` /
`validateNoConflictingDeletes()` against the table's current snapshot at commit time; if another writer
committed a conflicting change since the delta was built, the commit **throws and must be retried** (standard
Iceberg behavior, not something this design needs to build — it needs to be **handled**, i.e. the derivation job
must catch `CommitFailedException`/`ValidationException` and retry the whole delta-build-and-commit cycle, not
assume first-attempt success). Because §4's claimed-generation discipline already ensures only one job holds a
given `(instrument_token, trading_date, timeframe)` partition in `REPROCESSING` at a time, **genuine conflicting
concurrent writers to the exact same scope should not occur in normal operation** — this Iceberg-level retry is
a defensive safety net for the rare case of a second writer touching an overlapping day-partition file
concurrently (e.g. a different instrument's derivation job touching the same physical day-partition files),
not the primary concurrency control mechanism (that remains the Postgres `claimed_generation` claim, §4).

### Retry idempotency / crash between delete and append — resolved by single-snapshot commit

Because delete and append are now one commit (not two), "crash between delete and append" **as a distinct
failure mode is eliminated** — either the whole `RowDelta` commits (both effects visible together) or neither
does (job crash before `commitTransaction()` returns leaves the table completely unchanged, safely retryable
from scratch with no partial state to detect or clean up).

---

## 3. Corrected 1-minute source selection

No correction-sequence, `updated_at`, or version field is invented. Checked and confirmed absent from both:
- `HistoricalCandleIcebergSchema.java:24-42` (20 columns, listed in full in the preflight report §1 table) — no
  version/sequence/correction-count/updated-at field exists.
- `HistoricalArchiveRecord.java` (the Kafka event DTO) — same 20 logical fields, same absence.

Given §0's finding (live corrections never reach Iceberg at all), the realistic duplication source in Iceberg
today is **not** "corrected vs. uncorrected version of the same candle" but **backfill-chunk re-execution**:
`HistoricalArchiveRecord.recordId` is generated fresh via `UUID.randomUUID()` on every `publishCandle` call
(`HistoricalArchiveEventPublisher.java`, event construction), so a backfill job that is retried/resumed and
re-fetches an already-archived date range produces a **second, distinct Iceberg row** for the same
`(provider_instrument_token, candle_interval, bucket_start_time)` with a different `record_id`, different
`source_job_id`/`source_chunk_id`, and a later `ingested_at` — but (ordinarily) **identical OHLCV content**,
since the backfill provider API returns the same historical data each time for a closed, already-finalized
historical bar.

**Missing capability, explicitly identified (not invented):** there is no way, from the Iceberg row alone, to
distinguish "a legitimate re-publish of unchanged data" from "a materially different value because the upstream
provider itself corrected/restated historical data between two backfill runs" (rare for NSE equity/derivative
1-minute history, but not provably impossible — e.g. provider-side data restatement). The schema cannot
currently answer "which of two same-key rows is authoritative" except by **assuming `ingested_at` is monotonic
with correctness**, which is an unverified assumption, not a documented guarantee.

**Minimum safe architectural prerequisite (owner decision required, §8):** before building a derivation job that
must pick one authoritative 1m row per bucket, add **one new optional Iceberg column**,
`archive_sequence BIGINT` (or reuse `ingested_at` **only** if the team is willing to formally document "latest
`ingested_at` wins" as the tie-break rule). Until this is decided, the derivation job's interim, explicitly-flagged
rule is: **group archived 1m rows by `(provider_instrument_token, candle_interval, bucket_start_time)` and select
the row with the maximum `ingested_at`** — this is a pragmatic, stated assumption, not a fabricated guarantee, and
must be logged/metriced whenever more than one candidate row is found for a bucket so the assumption's frequency
of use is observable in production.

---

## 4. Complete partition processing — boundary definition

A `stale_candle_partitions` row (identity: `instrument_token, trading_date, timeframe`,
`V23__stale_candle_partitions.sql:26-38`) becomes `RECONCILED` **only when all of the following hold in the same
Postgres transaction**:
1. The Iceberg `RowDelta` commit for that exact `(instrument_token, trading_date, timeframe)` scope succeeded and
   its resulting snapshot id is recorded (§1).
2. `StaleCandlePartitionRepository.markReconciled(..., capturedGeneration, reconciledByJobId)` succeeds — which,
   per the existing, already-implemented and tested H2 fix, **only applies if `generation` still equals
   `capturedGeneration`** (i.e., no newer correction event advanced the generation since this job's
   `beginReprocessing` call captured it). This existing logic (`StaleCandlePartitionService.java:60-75`,
   `JdbcStaleCandlePartitionRepository`) is reused unchanged — Phase 5.2 does not need to rebuild it, only call
   it correctly from the new derivation job at the right point in the job's lifecycle (after the Iceberg commit,
   inside the Postgres completion transaction, not before).
3. If a newer correction arrived (`markReconciled` returns false because generation advanced), the service's
   existing `reconcile()` method already releases the row back to `PENDING_REPROCESS`
   (`StaleCandlePartitionService.java:67-75`) — **the Iceberg write this job already committed is not undone**
   (consistent with §1: Iceberg commits are not rolled back on a later Postgres-side staleness detection; the
   next reprocessing run will simply issue a fresh `RowDelta` that supersedes it again). This means a partition
   can pass through more Iceberg snapshots than strictly minimal under rapid repeated corrections — an accepted,
   bounded inefficiency, not a correctness bug.

### Chunked processing / partial output isolation

If a single derivation job run covers multiple `(instrument_token, trading_date, timeframe)` scopes in one Flink
job graph (likely, for throughput), **each scope's `RowDelta` must be its own independent Iceberg commit**, and
**each scope's Postgres reconciliation must be its own independent transaction** — a failure in one scope's
commit/reconciliation must never block or falsely complete another scope's. This means the job-level
`dataset_processing_jobs` row (one per overall run) and the per-partition `stale_candle_partitions` rows (many
per run) are reconciled **independently per partition**, not gated on the whole job's success — a job can be
"mostly successful" (most partitions reconciled) with a handful left `PENDING_REPROCESS`/`REPROCESSING` for
retry on the next scheduled run, without that being treated as the overall job having silently lost data (each
partition's own state is the source of truth, not the job's aggregate status).

### Failed-job resume

Any partition left `REPROCESSING` after a job crash is recovered via the already-implemented
`StaleCandlePartitionService.abandonReprocessing` (idempotent, tested) — the derivation job's scheduler-side
wrapper must call this for any partition whose claiming job is confirmed dead (Flink job reported `FAILED`/
`CANCELED`, or exceeded a timeout with no Postgres completion) before that partition can be claimed again.

---

## 5. Flink orchestration — corrected (no orchestration code exists today)

**Corrected finding: the existing Phase 4.3 manifest-publication-recovery scheduler does NOT implement, and
cannot be assumed to implement, any Flink job orchestration.** Verified: that scheduler (a Spring `@Scheduled`
method polling `dataset_manifest_publications` for stuck `PENDING` rows) only retries **Kafka publish** attempts
— it has no Flink REST client, no `flink run` invocation, no job-id persistence, and no cluster awareness of any
kind. `FLINK_EXECUTION_AND_RECOVERY.md` §2's phrase "the Spring app invokes `flink run`... (same pattern already
used for the Phase 4.3 ... scheduler)" is **imprecise**: the *scheduling cadence pattern* (a `@Scheduled` method)
is reusable; **the Flink-submission/polling logic itself does not exist anywhere and must be built new.**

### Required new components (all new, Phase 5.2 scope)

- **Submission**: a new Spring component, e.g. `DatasetDerivationJobSubmitter`, calling Flink's REST API
  (`POST /jars/:jarid/run` against the already-uploaded shaded jar, or `POST /jobs` if using the REST
  `JobSubmission` flow) against `flink-jobmanager:8081` — **not** shelling out to the `flink run` CLI from inside
  the Spring container (the CLI pattern is only used today by the dedicated, image-matched
  `flink-datalake-job-submit` one-shot container; invoking a CLI from the Spring app would require bundling the
  Flink client and its exact-matching classpath inside the Spring app image, an avoidable new coupling). REST
  submission is the correct, lower-coupling choice, but **this contradicts the preflight's phrasing** ("REST API
  (or shells out to the same `flink run` CLI pattern)") which incorrectly presented both as equally viable; the
  CLI option is rejected here.
- **Job-id persistence**: the Flink REST submission response's `jobid` must be persisted onto the
  `dataset_processing_jobs` row (**new column required**, e.g. `flink_job_id VARCHAR(32)` — not present in the
  Phase 5.1 schema today, confirmed by inspecting `V20__dataset_processing_jobs.sql`'s column list, which has no
  Flink-specific field).
- **Status polling**: a new `@Scheduled` poller queries `GET /jobs/:jobid` for every `dataset_processing_jobs` row
  in `RUNNING` status with a non-null `flink_job_id`, reconciling per §1's protocol.
- **App-restart recovery**: because `flink_job_id` is persisted in Postgres (not only in memory), a Spring app
  restart does not lose track of in-flight Flink jobs — the poller resumes from the persisted row on next
  scheduled tick. This is **why** persisting the job id is a hard requirement, not an optimization.
- **Duplicate-submission prevention**: before submitting, the submitter must check for an existing
  `dataset_processing_jobs` row with the same `idempotency_key` in `RUNNING` status with a non-null
  `flink_job_id` — reusing `DatasetProcessingJobService.startOrResume` (existing, unchanged) as the gate, so a
  second scheduler tick racing the first cannot double-submit the same logical work twice.
- **Cancellation/timeout**: a new configurable max-runtime (e.g. `dataset.derivation.max-runtime`); the poller
  issues `PATCH /jobs/:jobid?mode=cancel` if a job exceeds it, then marks the Postgres row `FAILED` (via the
  existing `DatasetProcessingJobService.fail`, unchanged) so it is eligible for `startOrResume`'s retry path.

### Exact new files required (Flink orchestration only — in addition to the derivation job itself, §Phase-5.2-preflight §8)

- `src/main/java/com/marketdata/historical/dataset/flink/DatasetDerivationJobSubmitter.java` (new)
- `src/main/java/com/marketdata/historical/dataset/flink/FlinkJobStatusPoller.java` (new, `@Scheduled`)
- `src/main/java/com/marketdata/historical/dataset/flink/FlinkRestClient.java` (new, thin wrapper over the
  JobManager REST API; no existing Flink REST client exists in the main app's classpath today — confirmed absent
  from `pom.xml`)
- Migration: add `flink_job_id VARCHAR(32)` (nullable) to `dataset_processing_jobs` (new migration, e.g.
  `V24__dataset_processing_jobs_flink_job_id.sql`) and optionally `produced_iceberg_snapshot_id BIGINT` (nullable,
  §1) in the same migration.

---

## 6. Timeframe semantics — session-aware bucketing (consolidated, corrected)

This section does not change the substance already finalized in `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` Part 1
(verified consistent with `CURRENT_STATE_VALIDATED.md` §1 and the existing `MultiTimeFrameAggregator`/
`TimeFrameBucketResolver` code); it restates it precisely for this corrected document's completeness, with one
addition from §0's new finding.

- **Timezone/session anchoring**: NSE normal session 09:15–15:30 IST. Bucket boundaries for 1h anchor at
  09:15/10:15/.../14:15 (final stub 14:15–15:30); for 3m/10m/30m anchor similarly from 09:15, not UTC-midnight
  epoch-floor (a deliberate change from the live aggregator's `TimeFrameBucketResolver`, justified because
  epoch-floor does not align to 09:15 for any of these timeframes).
- **Daily (1d)**: one row per IST trading date, not UTC calendar date.
- **Partial final bucket**: unlike the live path (which drops it, a confirmed gap, `CURRENT_STATE_VALIDATED.md`
  §1), the batch job **always flushes** the session's final bucket regardless of boundary-tick coincidence.
- **Missing 1m intervals**: a bucket with partial coverage is still emitted, flagged `is_partial = true`; a
  bucket with **zero** source candles is not fabricated — no row emitted, gap recorded via the existing
  `MISSING_RECOVERABLE` / `UNAVAILABLE_PROVIDER_LIMITATION` / `UNKNOWN_NOT_EVALUATED` states (already defined,
  `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` Part 3), reused unchanged.
- **Special sessions (Muhurat)**: consumed as-is from the calendar module's known-approximate modeling; dataset
  quality/lineage metadata records `session_type = SPECIAL` so the approximation is visible to consumers, never
  silently indistinguishable from a normal session.
- **Early closure**: not modeled (D5, explicitly out of Phase 5 scope); the batch job applies the full nominal
  session window and lets a genuinely early-closed date surface as a "missing data at session end" pattern
  rather than inventing a boundary.
- **OHLC/volume/OI aggregation parity**: first-open, last-close, max-high, min-low, volume summed, OI = last
  value (not summed) — identical rule to the live aggregator, carried forward unchanged, verified by the planned
  golden-fixture parity test suite (unchanged from the preflight report).
- **New, from §0**: because live-path candles never reach Iceberg, the batch job's 1m **input** is, today,
  **backfill-sourced data only**. For any date range where the live ingestion path is the only source of 1m data
  (e.g. "yesterday," not yet backfilled) and no backfill job has archived it, the batch derivation job has **no
  1m input to read from Iceberg at all** for that range — this must be classified as `UNKNOWN_NOT_EVALUATED` or
  `MISSING_RECOVERABLE` constituent status, never silently skipped without a recorded reason. **This materially
  narrows Phase 5.2's practical near-real-time usefulness until §0's gap is resolved** (datasets built this way
  will lag behind live data by however long it takes the backfill engine to catch up and archive each date).

---

## 7. Corrected proposed implementation file list (Phase 5.2, superseding the preflight's §8)

**New files:**
- `flink-datalake/src/main/java/com/marketdata/datalake/job/DatasetDerivationJob.java`
- `flink-datalake/src/main/java/com/marketdata/datalake/derivation/SessionAwareBucketResolver.java` (distinct
  from the existing `TimeFrameBucketResolver`)
- `flink-datalake/src/main/java/com/marketdata/datalake/derivation/CorrectedRowSelector.java` (implements the
  §3 interim `max(ingested_at)` tie-break, isolated behind its own class so the assumption is swappable once
  the §3 schema prerequisite is resolved)
- `flink-datalake/src/main/java/com/marketdata/datalake/iceberg/IcebergRowDeltaWriter.java` (the §2 single-
  snapshot equality-delete + append mechanism)
- `src/main/java/com/marketdata/historical/dataset/flink/DatasetDerivationJobSubmitter.java`
- `src/main/java/com/marketdata/historical/dataset/flink/FlinkJobStatusPoller.java`
- `src/main/java/com/marketdata/historical/dataset/flink/FlinkRestClient.java`
- `src/test/java/.../TimeframeAggregationParityTest.java` + golden fixtures (both modules)
- New migration (number to be confirmed against the latest applied migration at implementation time; this
  analysis does not assume V24 is still free): adds `flink_job_id`, `produced_iceberg_snapshot_id` to
  `dataset_processing_jobs`.

**Explicitly NOT changed:** `DataLakeArchiveJob.java`, `IcebergCompactionJob.java`,
`HistoricalCandleIcebergSchema.java` (no schema column changes needed per §2/§3's chosen approach — the new
`archive_sequence` column from §3 is a **deferred, owner-approval-gated** addition, not committed to in this
pass), Docker Compose, Kafka topic configuration, Phase 3/4 completed components.

---

## 8. Unresolved blockers and required owner decisions

1. **(Blocking, new)** Decide how to resolve §0: either (a) extend live-candle persistence to also call
   `HistoricalArchiveEventPublisher` (a Phase 3/4-adjacent change, outside this phase's stated boundaries unless
   explicitly approved), or (b) formally scope Phase 5.2/5.3's correction-reconciliation to **backfill-triggered
   re-archival only** and document that live-tick corrections do not yet propagate to the research-dataset layer
   at all (a real, user-facing limitation that must be disclosed, not silently absorbed).
2. **(Owner approval required)** Whether to add the `archive_sequence` (or equivalent) Iceberg column from §3, or
   accept the documented `max(ingested_at)` interim assumption indefinitely.
3. **(Owner approval required)** Confirm the new `dataset_processing_jobs.flink_job_id` /
   `produced_iceberg_snapshot_id` migration is acceptable as an addition to the Phase 5.1-frozen schema (additive,
   nullable columns — not a breaking change to anything Phase 5.1 already shipped and tested).
4. **(Unverified, carried forward from the preflight, unchanged)** Flink session-cluster spare capacity, real
   REST-submission reliability/latency, real `RowDelta` commit-conflict behavior at scale, and checkpoint/
   recovery behavior under simulated TaskManager failure — all require Docker/Flink runtime access this
   environment does not have.

---

## 9. Verdict

**READY FOR LIMITED UNIT-TEST IMPLEMENTATION ONLY.**

Justification: the Iceberg replacement mechanism (§2), partition-completeness logic (§4, reusing already-tested
Phase 5.1 services), and session-aware timeframe semantics (§6) are now corrected and internally consistent
enough to implement and unit/integration-test in isolation (embedded Postgres + local/H2 Iceberg catalog, no
Docker). **Full Phase 5.2 implementation is not yet ready** because: (a) §0 is an unresolved, blocking premise
question that changes what "correction reconciliation" even means in scope, (b) the Flink orchestration layer
(§5) does not exist in any form and is new, unverified-by-runtime infrastructure, and (c) two owner decisions
(§8 items 1–2) directly determine which code gets written for source-selection and correction-handling. Proceed
with: derivation-job core logic, `IcebergRowDeltaWriter`, session bucket resolver, and parity tests under
unit/integration coverage; hold Flink orchestration and correction-reconciliation wiring until §8 items 1–3 are
answered.
