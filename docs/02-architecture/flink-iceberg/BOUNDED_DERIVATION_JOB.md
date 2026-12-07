# Bounded Derivation Job (`DatasetDerivationJob`)

Source:
`flink-datalake/src/main/java/com/marketdata/datalake/job/DatasetDerivationJob.java`,
`derive/DerivationTaskSpec.java`, `derive/DerivationTaskProcessor.java`,
`derive/SessionAwareTimeframeDerivationEngine.java`, `derive/TimeFrame.java`,
`iceberg/IcebergRowDeltaWriter.java`; Spring-side orchestration:
`src/main/java/com/marketdata/historical/derivation/{FlinkRestClient,
DerivationOrchestrationService,DerivationJobStatusPoller,IcebergSnapshotInspectorClient,
FlinkJobState}.java`.

## 1. Purpose and execution model (Decision D8)

`DatasetDerivationJob` derives 3m/5m/10m/15m/30m/1h/1d candles from already-archived,
authoritative 1-minute Iceberg rows and publishes them back into `historical.candles`,
**one Iceberg snapshot per (instrument, trading date) task**. Per Decision D8
(`docs/archive/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md` §2), it runs as a **second,
separate bounded Flink job** submitted to the *same* existing session cluster as
`DataLakeArchiveJob`, triggered on a schedule by the Spring application rather than
running continuously — a bounded job (reads a fixed Iceberg snapshot range, processes,
commits, exits) is architecturally simpler to reason about for correctness than an
always-on streaming job, and the use case ("derive N/M/H/D candles from already-archived
1m data") has no sub-second-latency requirement.

## 2. Job graph

```mermaid
flowchart LR
    TASKS["DERIVATION_JOB_TASKS_FILE / _JSON\n(JSON array of DerivationTaskSpec)"] --> COLL[streamEnv.fromCollection]
    COLL --> MAP["map: DerivationTaskMapFunction\n(derive-timeframes)\none parallel element per (instrument, date) task"]
    MAP -->|open: per-subtask| CAT[(JdbcCatalog + Iceberg Table load)]
    MAP --> RESULT[DerivationTaskResult]
```

Each `DerivationTaskSpec` (one instrument + trading date pair) flows through the pipeline
as an **independent, parallel `DataStream` element** — this gives real distributed
parallelism along the natural partitioning granularity of the workload (instrument ×
date) without a custom Iceberg `RowData` source connector. Each parallel subtask performs
its own narrowly-scoped Iceberg read (one instrument, one day) and its own atomic
write-back, so task failures are isolated to the one instrument/date pair that failed.

Inside `DerivationTaskMapFunction.open()`, each subtask opens its **own** `JdbcCatalog`
connection and loads `historical.candles` (Flink's `RichFunction` lifecycle — the table
handle is `transient`, not serialized across the cluster). The actual work is delegated
to `DerivationTaskProcessor`, which is deliberately kept **Flink-free** so it is directly
unit-testable and reusable from a plain-Java/CLI recovery tool.

## 3. Bounded input, pinned snapshot reads

`DatasetDerivationJob.main()` reads an optional `DERIVATION_JOB_PINNED_SNAPSHOT_ID`
env var; if present, every task's scan is pinned to that exact Iceberg snapshot id via
`IcebergGenerics.ScanBuilder.useSnapshot(pinnedSnapshotId)`
(`DerivationTaskProcessor.scanOneMinuteCandles`). If absent, each subtask reads the
table's current snapshot at the time it opens its own catalog connection. Pinning a
snapshot id makes a single job run's input deterministic even if the archive job commits
new snapshots concurrently while derivation is executing.

The scan itself is narrowed with an Iceberg `Expression` filter
(`canonical_instrument_id` + `candle_interval='1m'`), then further narrowed **in memory**
to the task's `[sessionStart, sessionEnd)` window and optional `provider` — `bucket_start_time`
cannot be expressed as an Iceberg literal from the generic `Record` API, so this two-stage
narrow-then-exact-filter pattern mirrors the one already used by `IcebergRowDeltaWriter`.

## 4. Candle selection, derivation, and target timeframes

```mermaid
flowchart TD
    A[Scan 1m rows for task\npinned/latest snapshot] --> B{Already committed?\nisOperationAlreadyCommitted}
    B -->|yes| SKIP[Skip: return success\nalreadyCommitted=true]
    B -->|no| C[selectAuthoritativeCandidates\nrem-4.3 dedupe + sequence-wins]
    C --> D[Convert to ArchiveCandleRecord]
    D --> E{For each target\ntimeframe code}
    E --> F["SessionAwareTimeframeDerivationEngine.derive\n(session-anchored bucketing)"]
    F --> G[Build Iceberg Records\nvia IcebergArchiveRecordConverter]
    E --> H{more codes?}
    H -->|yes| E
    H -->|no| I{outputRows empty?}
    I -->|yes| J[Skip commit: return success\nproducedRows=0]
    I -->|no| K["IcebergRowDeltaWriter.replace(table, outputRows, operationId)"]
    K --> L[One atomic RowDelta commit\n= one Iceberg snapshot]
```

- **Authoritative 1m selection**: `IcebergRowDeltaWriter.selectAuthoritativeCandidates`
  (exposed as a public read-side entry point specifically for this job, per its javadoc)
  applies the same rem-4.3 rules used by the live-correction write path: duplicate
  records with identical values are deduplicated; when multiple candidates exist for the
  same equality key, the one with the strictly highest `archive_sequence` wins (a `null`
  sequence is treated as lowest precedence); genuinely conflicting equal-sequence,
  non-identical candidates throw `AuthoritativeCandleAmbiguityException` rather than
  being silently guessed.
- **Target timeframes**: `3m, 5m, 10m, 15m, 30m, 1h, 1d` — every `TimeFrame` enum value
  except `1m` (`SessionAwareTimeframeDerivationEngine.derive` rejects `ONE_MINUTE` with
  `IllegalArgumentException`). The exact set derived for a given task is whatever
  `task.getTargetTimeFrameCodes()` lists (caller-supplied, not hardcoded in the job).
- **Session-aware bucketing**: bucket boundaries are anchored at the task's own
  `sessionStart` (not epoch/UTC-midnight), so e.g. a 09:15 IST session's 1h buckets start
  at 09:15, not at the UTC hour boundary. The final bucket of a session is capped at
  `sessionEnd` even when the timeframe doesn't evenly divide the session length, and is
  always marked `partial`. **Missing buckets are never fabricated** — an in-session
  bucket with zero constituent 1-minute candles is simply omitted
  (`DerivationResult.missingBucketCount()` reports how many were skipped).
- **Deterministic record ids**: each derived candle's `recordId` is a name-based UUID
  (`UUID.nameUUIDFromBytes`, RFC 4122 v3) derived purely from `(canonicalInstrumentId,
  provider, timeFrame, bucketStartTime)` — re-running the exact same derivation twice
  produces byte-identical output records.
- Session boundary resolution (holidays, special/shortened sessions) is **not** performed
  by this module — `DerivationTaskSpec`'s javadoc states the module is deliberately
  calendar-agnostic; the Spring-side `DerivationSessionBoundaryResolver` (which owns
  `TradingCalendarServiceImpl`/`MarketSessionResolver`) resolves real session boundaries
  per date and bakes them into each task before submission.

## 5. Atomic RowDelta-based replacement semantics

`DerivationTaskProcessor.process()` calls
`IcebergRowDeltaWriter.replace(table, outputRows, task.operationId())` exactly once per
task, publishing **all** derived rows across **all** requested timeframes for that
(instrument, date) in a **single Iceberg `RowDelta` commit = one snapshot**. `replace()`:

1. Computes one equality-delete file (keyed on `canonical_instrument_id`,
   `candle_interval`, `bucket_start_time`) covering the rows being replaced, plus one
   Parquet data file for the new rows — written together, committed together via
   `table.newRowDelta().addDeletes(deleteFile).addRows(dataFile)...commit()`.
2. **Reader isolation**: because the delete and the new rows land in one commit, a reader
   using snapshot isolation can never observe a state where the old row is deleted but
   the new replacement is not yet visible (or vice versa) — this is deliberately *not*
   two sequential `overwrite()`/`append()` commits.
3. **Staleness protection**: before committing, the currently-committed row (if any) for
   each key is re-read, and any candidate whose sequence is not strictly newer is dropped
   as stale — a late-arriving, already-superseded correction can never regress the
   archive.
4. **Concurrent-writer conflict detection**: every attempt sets
   `conflictDetectionFilter` (scoped to the touched `canonical_instrument_id` +
   `candle_interval`), `validateNoConflictingDataFiles()`, and
   `validateNoConflictingDeleteFiles()`; a conflicting concurrent commit raises
   `CommitFailedException`/`ValidationException`, retried up to `MAX_COMMIT_RETRIES = 3`
   times (re-reading fresh committed state and re-running selection/staleness checks each
   time) before surfacing `IcebergConcurrentWriteConflictException`.
5. **Single-partition constraint**: all rows in one `replace()` call must resolve to one
   partition under the table's current spec; a multi-partition batch throws
   `IllegalArgumentException` (the caller must invoke `replace()` once per partition —
   satisfied automatically here because one task = one instrument + one trading day).

## 6. Idempotent execution and crash recovery

- **Durable operation id**: `DerivationTaskSpec.operationId()` is deterministic:
  `"derive:" + canonicalInstrumentId + ":" + tradingDate + ":" + join(targetTimeFrameCodes)`
  — the same task always produces the same operation id across restarts/retries.
- **Pre-flight short-circuit**: `DerivationTaskProcessor.process()` first calls
  `IcebergRowDeltaWriter.isOperationAlreadyCommitted(table, task.operationId())`, which
  scans `table.snapshots()` for a snapshot whose summary contains
  `marketdata.row-delta-operation-id = <operationId>`. If found, the task is skipped
  entirely (`DerivationTaskResult.success(..., alreadyCommitted=true)`) — **no
  re-derivation, no re-scan**.
- **Uncertain-commit-outcome recovery**: `replace()` itself re-checks the same
  `isOperationAlreadyCommitted` guard before doing any work, so re-invoking the exact same
  task after a process crash or network timeout around the original commit is always
  safe — this is what makes blind retry of an interrupted job run correct.
- **Zero-output is a safe no-op**: if a task's authoritative 1m scan yields zero rows in
  the session window (e.g. a synthetic/empty test case, or a genuinely data-free
  instrument/day), no commit is attempted at all —
  `DerivationTaskResult.success(..., producedRows=0)`. This exact path was exercised live
  this session (see §8).

## 7. Job submission / status-polling / cancellation / timeout lifecycle

```mermaid
sequenceDiagram
    participant Caller as Caller (API/scheduler)
    participant DOS as DerivationOrchestrationService
    participant DPJS as DatasetProcessingJobService (Postgres)
    participant FRC as FlinkRestClient
    participant JM as Flink JobManager REST
    participant Poller as DerivationJobStatusPoller (every 15s)
    participant SIC as IcebergSnapshotInspectorClient

    Caller->>DOS: submitDerivationBatch(instruments, dates, timeframes)
    DOS->>DOS: buildTasks() (skips non-trading dates)
    DOS->>DOS: computeIdempotencyKey(tasks) = SHA-256 of sorted operationIds
    DOS->>DPJS: startOrResume(TIMEFRAME_DERIVATION, idempotencyKey)
    alt job.flinkJobId() already set
        DOS-->>Caller: return existing job (no resubmission)
    else new job
        DOS->>FRC: submitJob(tasksJson)
        FRC->>JM: POST /jars/{jarId}/run (upload/cache jar first)
        JM-->>FRC: {jobid}
        FRC-->>DOS: flinkJobId
        DOS->>DPJS: recordFlinkJobId(job.id, flinkJobId)
    end
    loop every poll-interval-ms (default 15000)
        Poller->>DPJS: findRunningWithFlinkJobId(TIMEFRAME_DERIVATION)
        Poller->>FRC: pollStatus(flinkJobId)
        FRC->>JM: GET /jobs/{id}
        JM-->>FRC: state
        alt FINISHED
            Poller->>SIC: currentSnapshotId()
            SIC->>SIC: subprocess SnapshotInspector
            Poller->>DPJS: recordProducedSnapshot + complete(job.id)
        else FAILED or CANCELED
            Poller->>DPJS: fail(job.id, reason)
        else NOT_FOUND
            Poller->>Poller: leave RUNNING (manual/snapshot reconciliation)
        end
    end
```

- **Submission** (`DerivationOrchestrationService.submitDerivationBatch`,
  `src/main/java/com/marketdata/historical/derivation/DerivationOrchestrationService.java`):
  builds one `DerivationTaskSpecDto` per (instrument, trading date) in the requested
  range, skipping non-trading dates (resolved via `DerivationSessionBoundaryResolver`).
  Throws `IllegalStateException` if the whole range resolves to zero tasks.
- **Duplicate-submission prevention**: the idempotency key is the base64url(SHA-256) of
  the sorted, pipe-joined `operationId`s of every task in the batch — deterministic
  regardless of task-list ordering, so the *same scope* requested again (even after an
  app restart) resolves to the same `dataset_processing_jobs` row via
  `DatasetProcessingJobService.startOrResume`. If that row already has a `flinkJobId`,
  submission is skipped entirely and the existing job is returned unchanged.
- **Status polling**: `DerivationJobStatusPoller`
  (`@Scheduled(fixedDelayString = "${marketdata.historical.derivation.flink.poll-interval-ms:15000}")`)
  re-queries `findRunningWithFlinkJobId` on every sweep, so a job submitted before an
  application restart is picked back up automatically with no separate restart-recovery
  code path.
- **Cancellation**: `FlinkRestClient.cancel(flinkJobId)` issues `PATCH /jobs/{id}?mode=cancel`
  best-effort; it is used when a job is superseded or stuck, and failures are logged, not
  thrown — callers must not assume cancellation succeeded.
- **Tri-state submission-failure reconciliation (Batch 3 / R1.07)**:
  `FlinkRestClient.findJobIdByName()` returns a sealed `JobLookupResult`
  (`Found(jobId)` / `ConfirmedNotFound()` / `Uncertain(reason)`) instead of an ambiguous
  `Optional<String>`, distinguishing "the `/jobs/overview` listing was read successfully
  and genuinely contains no match" from "the listing itself could not be read" (Flink
  unreachable, malformed response, etc.). Both the synchronous submission-failure catch
  in `DerivationOrchestrationService` and `DerivationJobRecoveryScheduler`'s stuck-`RUNNING`
  sweep treat `Uncertain` identically: never resubmit, never fail — the row is left as-is
  (`submissionAttemptedAt` set, no `flinkJobId`) for a later reconciliation attempt once
  Flink becomes reachable again. Only `ConfirmedNotFound` allows the original submission
  failure to be treated as genuine.
- **Shared Docker volume for results files (Batch 3 / R1.08)**: the per-task results file
  (`DerivationResultFileSink`) is written by whichever `flink-taskmanager` container
  executes the parallelism-1 sink, then read back by `app`'s `DerivationJobStatusPoller`.
  `docker-compose.yml` now mounts a dedicated `flink-derivation-results-data` named volume
  into `app`, `flink-jobmanager`, and `flink-taskmanager` (ownership-fixed once via a
  `flink-derivation-results-dir-init` one-shot init container, mirroring the pre-existing
  `flink-checkpoint-dir-init` pattern), so both sides see the identical file instead of
  independent container-local filesystems. `app`'s
  `marketdata.historical.derivation.flink.rest-base-url` is also now explicitly set to
  `http://flink-jobmanager:8081` (previously absent/defaulting to an unreachable
  `localhost:8081` from inside the container network — see `KNOWN_ISSUES.md` KI-49).
- **Timeout handling — known gap**: `FlinkJobState.NOT_FOUND` (HTTP 404 from `GET
  /jobs/{id}`, e.g. after a JobManager restart clears in-memory archived-job history) is
  **deliberately left `RUNNING`** rather than auto-failed, per `FlinkJobState`'s javadoc:
  "the JobManager having 'forgotten' a job id it issued is an anomaly requiring operator
  judgment... since the job may in fact have committed successfully before being
  evicted." **Unlike** the export-job path (`ExportJobRecoveryScheduler`, which reclaims
  rows stuck `RUNNING` past an age threshold), there is **no equivalent age-based
  "stuck-RUNNING" reclaim scheduler for `TIMEFRAME_DERIVATION` jobs** in the current
  source — a derivation job whose Flink job id becomes permanently un-pollable (and never
  reports a terminal state) has no automatic path back to a terminal `dataset_processing_jobs`
  state short of manual intervention. **Recommended known-issues register entry.**
- **Iceberg commit reconciliation (Batch 3 / R1.06 rewrite)**: on `FINISHED`, the poller no
  longer infers "the produced snapshot" from the table's current global Iceberg HEAD at poll
  time (an unrelated concurrent commit — another derivation job, a correction, or compaction
  — could satisfy that bare check without this job having committed anything). It instead
  derives `operationIdsRequiringConfirmation` from the parsed results-file lines where
  `producedCandleCount > 0 && operationId != null` (deliberately excluding legitimate
  zero-candle results and `skippedAlreadyCommitted` results, whose Iceberg evidence may
  predate this job's own `preSubmissionIcebergSnapshotId` baseline), and calls
  `IcebergSnapshotInspectorClient.resolveJobSnapshot(operationIds, preSubmissionIcebergSnapshotId)`
  — which spawns `SnapshotInspector resolve-job-snapshot` to walk the table's snapshot history
  in ascending `sequenceNumber()` order and find the snapshot that first made every listed
  task's output visible. If every listed operation id is legacy (no `operationId` recorded) or
  the task list is empty, it falls back to the old `currentSnapshotId()` check. If
  `resolveJobSnapshot` cannot yet confirm every operation id, the job is deliberately left
  `RUNNING` (logged as a warning) for the next poll sweep rather than failed or completed
  without evidence — see `KNOWN_ISSUES.md` KI-47 for the retry-count caveat (bounded in
  *rate*, unbounded in *total attempts*).
- **Identity-based output reconciliation (Batch 3 / R1.09)**: `verifyOutputCommitted()` now
  checks `DatasetProcessingJobTaskRepository.findExpectedTasks(jobId)` (populated from
  `dataset_processing_job_tasks`, `V39`, written before Flink submission). If non-empty, it
  performs strict identity-based reconciliation against the parsed results-file lines
  (detecting unidentifiable, missing, unexpected, and duplicate `operationId`s) instead of
  merely comparing line counts; legacy jobs submitted before this table existed fall back to
  the original `expectedTaskCount` line-count check. Blank lines are now filtered **before**
  any count-based check (a pre-existing bug could previously produce a false "incomplete
  output" failure when the results file had trailing blank lines).
- **Stale-partition reconciliation** (Batch 5.3 extension): if the terminal job was
  submitted on behalf of a `StalePartitionReprocessingScheduler` claim, `FINISHED` also
  calls `StaleCandlePartitionService.reconcile(...)` (which releases the partition back
  to `PENDING_REPROCESS` if a newer correction arrived mid-flight), and any other
  terminal outcome calls `abandonReprocessing(...)` so the partition is retried rather
  than left stuck `REPROCESSING` forever.

## 8. Verified vs. not independently re-verified

**Verified via real runtime evidence this session**
(`docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md`): the `flink-datalake-job` shaded
jar was rebuilt from current source and submitted via `flink run -d -m flink-jobmanager:8081`
with real env vars pointing at the Postgres-JDBC Iceberg catalog and real Garage S3
endpoint/credentials. A first attempt surfaced a genuine `NoResourceAvailableException`
(parallelism 4 requested, only 2 slots available); resubmission with
`DERIVATION_JOB_PARALLELISM=1` reached Flink state **`FINISHED`**
(JobID `4bd8dd0f71d714fe416241a9c24d5a47`). TaskManager logs confirmed a real
(non-mocked) execution: `S3FileIO` loaded, Iceberg table metadata refreshed from a real
object in Garage, a real filtered `SnapshotScan` executed, **0 matching data files found**
for the synthetic test instrument/date — correctly exercising the empty-result/no-commit
path described in §6, task completed cleanly.

**Not independently re-verified in this documentation pass**:

- No populated-data (non-empty-result) derivation run with real OHLCV output at volume
  has been executed against the live cluster (explicitly listed as a remaining gap in
  `SESSION_EVIDENCE_SUMMARY.md`) — the atomic `RowDelta` replace path, authoritative
  candle selection under real duplicate/correction data, and multi-timeframe output in
  one commit are implemented and unit-tested but not runtime-verified end-to-end with
  real data.
- The Spring app's own `FlinkRestClient`/`DerivationOrchestrationService` submission code
  path (as opposed to the equivalent `flink run` CLI path used in the verified evidence
  above) has not itself been used to trigger a live submission.
- Concurrent-writer conflict retry behavior (`MAX_COMMIT_RETRIES`), the `NOT_FOUND`
  reconciliation gap noted in §7, and checkpoint/restart recovery under a simulated
  TaskManager failure are design-time/unit-test-level verified only, per
  `docs/archive/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md` §4.
