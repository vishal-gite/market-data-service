# Corrections and Reconciliation

The PostgreSQL correction fixture observes the real outbox written by the correction transaction and verifies that a failure after the final write rolls back the candle, correction audit, and outbox. The late-tick path updates extrema, tick count and available positive OI under the existing policy. It preserves open, close, and volume because the original full tick chronology is unavailable for rebuilding a provider candle.

A correction transaction locks the persisted candle row before deriving its next values. Concurrent late ticks for the same token, timeframe and bucket therefore compose against the committed predecessor. The incremented correction sequence, before/after record and outbox intent remain in the same transaction. Delivery across topics and after outbox retry can arrive out of order.

This document describes the end-to-end subsystem that turns a late-arriving
exchange tick into a durably-published correction event, propagates that
correction into the historical Iceberg data lake, and reconciles the affected
partition back to a known-good state — including how the system protects
itself against duplicate/out-of-order correction redelivery, concurrent
writers, cross-provider conflicts, and a newer correction arriving while an
older reprocessing job is still in flight.

It is intended for an engineer debugging a production correction/
reconciliation incident (stuck `REPROCESSING` partitions, duplicate Kafka
events, `AuthoritativeCandleAmbiguityException`, `IcebergConcurrentWriteConflictException`,
etc.) and assumes familiarity with the codebase's module layout (main Spring
module vs. the separate `flink-datalake` module, which never shares a
classpath with the main module).

Every class, table, column and behavior named below was verified against the
source in this repository at the time of writing; see "Source files
inspected" for the exact list. Where the implementation is ambiguous,
intentionally simplified, or not yet runtime-verified, this is called out
explicitly in section 7 rather than guessed at.

---

## 1. Overview

### 1.1 The real classes, in lifecycle order

| Step | Component | Module |
|---|---|---|
| 1 | `CandleCorrectionEngine.handleLateArrivingTick` | main (`com.marketdata.candle.correction`) |
| 2 | `CandleCorrectionOutboxRepository.insertPending` (same transaction as step 1) | main (`com.marketdata.candle.correction.outbox`) |
| 3a | `CandleCorrectionPublishingListener` (AFTER_COMMIT nudge) → `CandleCorrectionOutboxDispatcher.dispatchNow` | main |
| 3b | `CandleCorrectionOutboxDispatcher.sweepPending` (`@Scheduled`, crash-recovery sweep) | main |
| 4 | `KafkaCandleCorrectionEventPublisher.publish` → topic `marketdata.candles.corrected` | main |
| 5 | `CandleCorrectionReconciliationConsumer.onCorrection` (`@KafkaListener`) → `StaleCandlePartitionService.markStale` | main (`com.marketdata.historical.derivation` / `.dataset`) |
| 6 | `StalePartitionReprocessingScheduler.reprocessPendingPartitions` (`@Scheduled`) claims + submits | main |
| 7 | `DerivationOrchestrationService.submitDerivationBatch` → `FlinkRestClient` submits `DatasetDerivationJob` | main |
| 8 | Flink `DatasetDerivationJob` runs `DerivationTaskProcessor`, which calls `IcebergRowDeltaWriter.selectAuthoritativeCandidates` / `.replace(table, rows, operationId)` | `flink-datalake` |
| 9 | `DerivationJobStatusPoller.pollRunningDerivationJobs` (`@Scheduled`) polls Flink REST, and on `FINISHED` calls `StaleCandlePartitionService.reconcile` (generation-guarded) | main |

### 1.2 Lifecycle diagram

```mermaid
sequenceDiagram
    participant Tick as Late NormalizedTick
    participant Engine as CandleCorrectionEngine
    participant DB as Postgres (candle_corrections + candle_correction_outbox)
    participant Listener as CandleCorrectionPublishingListener
    participant Dispatcher as CandleCorrectionOutboxDispatcher
    participant Kafka as Kafka: marketdata.candles.corrected
    participant Consumer as CandleCorrectionReconciliationConsumer
    participant StaleSvc as StaleCandlePartitionService
    participant Scheduler as StalePartitionReprocessingScheduler
    participant Orchestration as DerivationOrchestrationService
    participant Flink as Flink DatasetDerivationJob
    participant Writer as IcebergRowDeltaWriter
    participant Poller as DerivationJobStatusPoller

    Tick->>Engine: handleLateArrivingTick(tick, closedKey)
    Note over Engine,DB: @Transactional: correction write +<br/>outboxRepository.insertPending(record) -- atomic
    Engine->>DB: saveCorrection + insertPending (same tx)
    Engine->>Listener: eventPublisher.publishEvent(record)
    Note over Listener: @TransactionalEventListener(AFTER_COMMIT)<br/>fires only after the tx above commits
    Listener->>Dispatcher: dispatchNow(correctionId)
    Dispatcher->>DB: claimById (FOR UPDATE SKIP LOCKED semantics)
    Dispatcher->>Kafka: publish(envelope) [sync ack wait]
    Dispatcher->>DB: markPublished
    Note over Dispatcher,DB: sweepPending() runs independently every<br/>sweep-interval-ms, finds any still-PENDING row<br/>(crash recovery independent of the nudge above)
    Kafka->>Consumer: @KafkaListener onCorrection
    Consumer->>StaleSvc: markStale(instrumentToken, tradingDate, "1m", correctionId)
    Note over StaleSvc: generation-aware, ledger-deduped upsert (rem-4.5)
    Scheduler->>StaleSvc: findPendingReprocess() [sweep]
    Scheduler->>StaleSvc: beginReprocessing(...) [captures generation]
    Scheduler->>Orchestration: submitDerivationBatch(...)
    Orchestration->>Flink: FlinkRestClient submits job
    Flink->>Writer: selectAuthoritativeCandidates + replace(table, rows, operationId)
    Note over Writer: authoritative selection, staleness guard,<br/>conflict-retry (rem-4.3/4.4)
    Poller->>Flink: poll Flink REST /jobs/:id
    Poller->>StaleSvc: reconcile(..., capturedGeneration, jobId) on FINISHED
    Note over StaleSvc: RECONCILED only if generation == capturedGeneration,<br/>else STALE_RELEASED_FOR_REPROCESS
```

---

## Committed live candle reconstruction

The NIFTY-first profile enables `marketdata.candle.committed-reconstruction`. V48 records the provider on newly qualified ticks and creates a rebuild queue. The accepted exchange-wire tick batch and its canonical provider/token/minute work keys commit together. Spool replay uses the same batch writer. Existing ticks acquire no retroactive authority from the migration.

The admitted gateway processes ready minutes from repeatable-read snapshots. Each job locks its work row and serializes writes for the same token. The worker orders accepted observations by exchange time, original ingress and persisted tick ID. It starts volume from the preceding observed cumulative value on the same IST date and recomputes the first following observed-volume minute. Missing cumulative values supply no increments. A lower nonnegative value starts a new baseline. OI uses the last nonnegative observation in event order and remains null when missing. Rollups use the exact closed grid of observed 1m bars. A gap, canonical mismatch or loss of previously counted evidence withholds a replacement.

Changed 1m, 5m and 15m bars, row-local sequences, before/after images, and stable base or correction publication intents commit with the work acknowledgement. The base-minute archive intent shares that transaction. The scheduled outboxes publish after commit. A retry keeps the same logical identity. Live rollup corrections use the ordinary correction topic. Historical derivation follows the revised base minute. Existing archived revisions and source dispositions retain their original boundaries. The Flink candle archive consumes committed Kafka records. Transactional MBDC candle and historical writes record the archive intent in their database transaction and let the scheduled archive dispatcher claim it after commit. A rollback leaves neither an archive intent nor an immediate send. Wire timestamps and the reconstruction time serve different purposes. The latter is the earliest availability of the newly computed version.

## 2. Correction detection and outbox-based durable publication

### 2.1 Detection and sequence assignment

`CandleCorrectionEngine.handleLateArrivingTick` (`src/main/java/com/marketdata/candle/correction/CandleCorrectionEngine.java`)
is the sole entry point, invoked as a `LateTickHandler` when a tick arrives for
an already-closed candle bucket. It:

1. Looks up the existing persisted `CandleBar` for the closed key; if absent,
   logs an error and returns `Optional.empty()` (cannot correct a candle that
   was never persisted).
2. Recomputes `high`/`low`/`openInterest`/`tickCount` from the late tick
   (`close` is deliberately left invariant "unless the late tick had later
   nanos" per the in-code comment — the current implementation never actually
   changes `close`).
3. Validates the corrected candle via `CandleIntegrityValidator.validateOrThrow`.
4. Calls `candleRepository.applyCorrection(corrected)`, which atomically
   increments and returns the persisted `correction_sequence` ordinal. This
   integer — **never a wall-clock timestamp** — is the deterministic tie-break
   key `IcebergRowDeltaWriter` later uses for authoritative selection (section 3).
5. Builds a `CandleCorrectionRecord` (`src/main/java/com/marketdata/candle/model/CandleCorrectionRecord.java`):
   `correctionId` (random `UUID`), `instrumentToken`, `bucketStartTime`,
   `timeFrame`, `originalCandle`, `correctedCandle`, `reason` (currently always
   the literal `"LATE_EXCHANGE_TICK_INSERTION"`), `appliedAt`, and
   `correctionSequence`.
6. Persists the correction (`candleRepository.saveCorrection`).

### 2.2 Same-transaction durable outbox write (rem-4.1)

Immediately after `saveCorrection`, the **same** `@Transactional` method calls
`outboxRepository.insertPending(record)`
(`src/main/java/com/marketdata/candle/correction/outbox/CandleCorrectionOutboxRepository.java`),
which inserts one row into `candle_correction_outbox`
(`V25__candle_correction_outbox.sql`):

```sql
CREATE TABLE candle_correction_outbox (
    correction_id UUID NOT NULL PRIMARY KEY,
    instrument_token BIGINT NOT NULL,
    bucket_start_time TIMESTAMPTZ NOT NULL,
    timeframe TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'DISPATCHING', 'PUBLISHED', 'FAILED')),
    attempt_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_attempt_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ
);
CREATE INDEX candle_correction_outbox_pending_idx
    ON candle_correction_outbox (created_at)
    WHERE status IN ('PENDING', 'DISPATCHING');
```

Because the insert happens inside `CandleCorrectionEngine`'s own
`@Transactional` method, a rollback removes the correction *and* the outbox
row together, and a crash strictly after commit always leaves a recoverable
`PENDING` row — even if nothing downstream ever runs the publish attempt. This
closes the prior gap where the old `AFTER_COMMIT` listener was itself the only
publish path (a crash between commit and that listener running silently lost
the event).

`eventPublisher.publishEvent(record)` is still called at the end of the
transactional method, but it is now **only a low-latency nudge**, not the
durability mechanism.

### 2.3 Dispatch: fast-path nudge vs. scheduled sweep

`CandleCorrectionOutboxDispatcher`
(`src/main/java/com/marketdata/candle/correction/outbox/CandleCorrectionOutboxDispatcher.java`)
is the only component that ever reads outbox rows and attempts the actual
Kafka/archive publish, via two independent paths:

- **Fast path**: `CandleCorrectionPublishingListener`
  (`@TransactionalEventListener(phase = AFTER_COMMIT)`) calls
  `dispatcher.dispatchNow(correctionId)`, which attempts
  `outboxRepository.claimById(correctionId)` and dispatches only if it won the
  claim (a no-op, not an error, if a concurrent sweep already claimed/published
  it).
- **Scheduled sweep**: `sweepPending()`, annotated
  `@Scheduled(fixedDelayString = "${marketdata.candle.correction.outbox.sweep-interval-ms:15000}")`,
  calls `outboxRepository.claimBatch(sweepBatchSize)` (default batch size
  100) and dispatches every claimed row. **This is the actual crash-recovery
  mechanism** — it runs independently of whether the fast path ever fired.

Claim/dispatch mechanics (`JdbcCandleCorrectionOutboxRepository`):

```sql
UPDATE candle_correction_outbox
SET status = 'DISPATCHING', last_attempt_at = now()
WHERE correction_id IN (
    SELECT correction_id FROM candle_correction_outbox
    WHERE status = 'PENDING'
    ORDER BY created_at ASC
    LIMIT :limit
    FOR UPDATE SKIP LOCKED
)
RETURNING correction_id, payload, attempt_count
```

`FOR UPDATE SKIP LOCKED` lets multiple concurrent sweeps (another instance, or
an overlapping scheduled run on the same instance) claim disjoint batches
safely without blocking on each other.

`dispatch(entry)` resolves a trace id, resolves the canonical instrument id
(`CanonicalInstrumentIdResolver`), builds a `MarketEventEnvelope<CandleCorrectionRecord>`,
validates it against `MarketEventSchemaRegistry`, then calls
`correctionPublisher.publish(envelope).get(publishAckTimeoutSeconds, TimeUnit.SECONDS)`
— a **synchronous wait for a broker ack** (or the publisher's own DLQ-spool
fallback), unlike the old fire-and-forget listener. Only after a confirmed ack
does it call `archiveEventPublisher.publishCorrectedCandle(...)`
(Batch 2 / R1.10-R1.14: durably recorded in the `historical_archive_outbox`
transactional outbox, `V38`, with a deterministic `logicalEventId` and its own
independent claim/dispatch/retry path — never allowed to affect the correction
outbox row's own PUBLISHED/FAILED outcome; replaces the prior
`HistoricalArchiveSpooler`/`HistoricalArchiveSpoolReplayEngine` disk-spool
mechanism) and then `outboxRepository.markPublished(entry.correctionId())`.

On any exception, `markFailed(correctionId, error, maxAttempts)` runs:

```sql
UPDATE candle_correction_outbox
SET attempt_count = attempt_count + 1,
    last_error = :error,
    status = CASE WHEN attempt_count + 1 >= :maxAttempts THEN 'FAILED' ELSE 'PENDING' END
WHERE correction_id = :id
```

— reverting to `PENDING` for the next sweep unless the attempt cap
(`marketdata.candle.correction.outbox.max-attempts`, default 10) is reached, in
which case it becomes terminal `FAILED` (kept for operator visibility/metrics,
never silently dropped).

### 2.4 Kafka publication and delivery semantics

`KafkaCandleCorrectionEventPublisher`
(`src/main/java/com/marketdata/publishing/kafka/KafkaCandleCorrectionEventPublisher.java`)
publishes to `topicProperties.candlesCorrected()` (`marketdata.candles.corrected`)
using the same durable/idempotent `acks=all` `durableKafkaTemplate` as other
critical financial events, partitioned by the same `PartitionKeyResolver`
logic as the rest of the platform (so correction events for one instrument
stay ordered relative to each other). On a Kafka send failure it records a
circuit-breaker failure and routes to `PublishingDlqHandler.routeToFallback`
(disk spool), then rethrows so the outbox dispatcher's own `markFailed` path
also runs.

**Delivery guarantee is at-least-once, not exactly-once** (documented
explicitly in the dispatcher's class javadoc): `correctionId` (a stable
`UUID`) is carried through the envelope as the idempotency key every
downstream consumer must de-duplicate against. A duplicate dispatch — e.g. the
process crashes after a successful Kafka ack but before `markPublished`
commits — produces a second Kafka record with the identical `correctionId`.
Exactly-once would require a distributed transaction spanning Postgres and
Kafka, explicitly out of scope.

---

## 3. Authoritative candle selection algorithm

All of this lives in one class: `IcebergRowDeltaWriter`
(`flink-datalake/src/main/java/com/marketdata/datalake/iceberg/IcebergRowDeltaWriter.java`).
It is used both internally by `replace(...)` before every commit, and exposed
read-only via the public `selectAuthoritativeCandidates(List<Record>)` wrapper
reused by `DerivationTaskProcessor` for pre-aggregation selection of scanned
1-minute rows (no duplicated logic between the write path and the derivation
read path).

### 3.1 Equality key and precedence

The equality key is `(canonical_instrument_id, candle_interval, bucket_start_time)`
(`equalityKey(Record)`) — **not** `provider_instrument_token`, because both the
backfill and live-correction archive-publishing paths resolve
`canonical_instrument_id` from the candle's own `bucketStartTime`-as-of
identity, making it stable across providers, whereas the raw provider token
alone is ambiguous cross-provider.

Precedence is the `archive_sequence` field (`HistoricalCandleIcebergSchema`,
field 21, `optional(..., Types.IntegerType.get())`) — the same
`correction_sequence` ordinal `CandleCorrectionEngine` assigned in section 2.1,
propagated through the archive pipeline. A `null` `archive_sequence` (legacy,
pre-sequence schema-version-1 rows) is treated as `Integer.MIN_VALUE` — the
lowest possible precedence (`sequenceValue(Record)`).

### 3.2 Pseudocode: `selectAuthoritative` (per-key reduction within one batch)

```pseudo
function selectAuthoritative(newRows):
    byKey = groupBy(newRows, equalityKey)
    result = []
    for (key, candidates) in byKey:
        result.append(selectAuthoritativeForKey(key, candidates))
    return result

function selectAuthoritativeForKey(key, candidates):
    if len(candidates) == 1:
        return candidates[0]

    maxSeq = max(sequenceValue(c) for c in candidates)       # null -> MIN_VALUE
    tiedAtMax = [c for c in candidates if sequenceValue(c) == maxSeq]

    if len(tiedAtMax) == 1:
        return tiedAtMax[0]                                   # highest-sequence wins

    # two or more candidates tie at the highest sequence
    first = tiedAtMax[0]
    if all(candleValuesEqual(first, c) for c in tiedAtMax[1:]):
        return first                                           # identical duplicates: dedup silently

    # tied AND not value-identical: a genuine, unresolved conflict
    throw AuthoritativeCandleAmbiguityException(key, maxSeq, tiedAtMax)
```

`candleValuesEqual` compares a fixed field list (`VALUE_COMPARISON_FIELDS`):
`provider, provider_instrument_token, exchange, segment, trading_symbol,
bucket_end_time, open, high, low, close, volume, open_interest,
schema_version`. Provenance-only fields (`record_id`, `source_job_id`,
`source_chunk_id`, `ingested_at`) are deliberately excluded — two
independently-archived copies of the *identical* candle legitimately differ in
provenance metadata and that alone must never classify them as conflicting.

`AuthoritativeCandleAmbiguityException`
(`flink-datalake/.../iceberg/AuthoritativeCandleAmbiguityException.java`) is
thrown for exactly two real-world triggers that land in the same code path:

- **Conflicting-equal-sequence**: two corrections computed from different
  inputs both claim the same `archive_sequence` for the same key (a genuine
  concurrent-correction race manifesting as duplicate sequence allocation).
- **Cross-provider conflict**: two providers' candles both resolve to the same
  `canonical_instrument_id`/bucket and tie at the same sequence but differ in
  value (e.g. differing `provider` field, see `VALUE_COMPARISON_FIELDS`).

The exception message includes the equality key, the tied sequence, and the
conflicting candidates' `provider`/`record_id` values; callers (a
correction/reconciliation job) are expected to catch it, route the conflict
for explicit operator/policy resolution, and must not blindly retry with the
same inputs.

### 3.3 Staleness guard against already-committed state: `dropStaleAgainstCommitted`

Before writing anything, `replace(...)` reads back whatever is *currently
committed* for each selected candidate's equality key
(`readCommittedSequences`, an `IcebergGenerics.read(table).where(filter)` scan
narrowed only by `(canonical_instrument_id, candle_interval)` — `bucket_start_time`
cannot be expressed as an Iceberg literal from the generic `Record` API's
`OffsetDateTime` representation, so exactness is enforced afterward in memory
via the full `equalityKey()` string comparison) and drops any candidate that is
not strictly newer:

```pseudo
function dropStaleAgainstCommitted(table, candidates):
    committed = readCommittedSequences(table, candidates)   # key -> max archive_sequence currently committed
    accepted = []
    for candidate in candidates:
        key = equalityKey(candidate)
        committedValue = committed.get(key, MIN_VALUE)
        incomingValue  = sequenceValue(candidate)
        eitherHasSeqInfo = committedValue > MIN_VALUE or incomingValue > MIN_VALUE
        if eitherHasSeqInfo and incomingValue <= committedValue:
            drop candidate                                   # stale: never regress an archived correction
        else:
            accepted.append(candidate)
    return accepted
```

If **both** sides are legacy (`null`/`MIN_VALUE`), staleness cannot be
determined at all and the candidate is let through unchanged — identical to
this writer's pre-rem-4.3 behavior for that case, so legacy-only data flows
are not regressed. If only one side carries real sequence information, a real
sequence (even `0`) always outranks "unknown legacy" (see
`replaceAllowsSequencedRowToOverrideLegacyCommittedRowWithNullSequence` in
section 6).

### 3.4 Empty-result / no-commit handling

If `dropStaleAgainstCommitted` reduces the batch to nothing (every candidate
was stale or a no-op duplicate), `replace(...)` logs and returns without
committing — it never writes an empty/meaningless snapshot.

### 3.5 Concurrent-write conflict detection, bounded retry, and operation-id idempotency

`replace(Table table, List<Record> newRows, String operationId)` is the full
signature (rem-4.4). High-level flow:

```pseudo
function replace(table, newRows, operationId):
    if isOperationAlreadyCommitted(table, operationId):
        return   # safe no-op: a prior attempt with this exact id already committed

    for attempt in 1..MAX_COMMIT_RETRIES (3):
        table.refresh()                       # fresh schema/spec/committed-state every attempt
        authoritative = selectAuthoritative(newRows)          # may throw AuthoritativeCandleAmbiguityException
        rowsToApply   = dropStaleAgainstCommitted(table, authoritative)
        if rowsToApply is empty:
            return                              # no-op, nothing survives

        write equality-delete file (keyed on canonical_instrument_id, candle_interval, bucket_start_time)
        write data file for rowsToApply
        try:
            table.newRowDelta()
                 .addDeletes(deleteFile).addRows(dataFile)
                 .set(OPERATION_ID_PROPERTY, operationId)
                 .conflictDetectionFilter(<OR of (instrument_id == x AND interval == y) per row>)
                 .validateNoConflictingDataFiles()
                 .validateNoConflictingDeleteFiles()
                 .validateFromSnapshot(table.currentSnapshot().snapshotId())   # if a snapshot exists
                 .commit()
            return   # success: one atomic snapshot, deletes+inserts both visible together
        except (CommitFailedException | ValidationException) as conflict:
            lastConflict = conflict
            continue   # retry from table.refresh() with fresh state

    throw IcebergConcurrentWriteConflictException(operationId, MAX_COMMIT_RETRIES, lastConflict)
```

Key points, each grounded in the method body
(`IcebergRowDeltaWriter.java` lines ~190-300):

- **Operation-id idempotent retry safety**: `isOperationAlreadyCommitted(table, operationId)`
  scans `table.snapshots()` for one whose `summary().get(OPERATION_ID_PROPERTY)`
  (`"marketdata.row-delta-operation-id"`) equals the supplied id. A caller that
  crashed or timed out around an earlier commit of unknown outcome can simply
  re-invoke `replace(...)` verbatim with the same `operationId`; if the earlier
  attempt actually succeeded, this call is a safe no-op instead of risking a
  duplicate/conflicting commit.
- **conflictDetectionFilter** is conservatively scoped to
  `(canonical_instrument_id == x AND candle_interval == y)` per row, ORed
  together — not narrowed further to `bucket_start_time` for the same
  `OffsetDateTime`-literal limitation as section 3.3's read. A concurrent
  commit touching an unrelated instrument/interval is correctly allowed to
  proceed independently in parallel; one touching the same instrument/interval
  invalidates this commit attempt.
- **Bounded retry**: `MAX_COMMIT_RETRIES = 3`. Schema, spec, and the staleness
  baseline are recomputed from a freshly-refreshed `Table` on every attempt
  (never cached across retries), so a concurrent partition-spec change or a
  concurrent commit that landed since the previous attempt is always picked up
  before retrying rather than fought against with stale information.
- After exhausting retries, `IcebergConcurrentWriteConflictException` is
  thrown, wrapping the last `CommitFailedException`/`ValidationException`.
- **One-partition constraint**: all rows in one `replace(...)` call must
  resolve to the same Iceberg partition under the current spec
  (`distinctPartitions.size() > 1` throws `IllegalArgumentException`). A
  caller spanning multiple partitions must call `replace` once per partition.

---

## 4. Stale-partition tracking

### 4.1 Identity and table shape

`stale_candle_partitions` (`V23__stale_candle_partitions.sql`) is keyed by the
stable tuple `(instrument_token, trading_date, timeframe)` — **deliberately
not a timestamp**, since a timestamp cannot serve as a logical identity (two
corrections to the same candle would be indistinguishable or collide depending
on clock resolution, and idempotent re-marking would be undetectable):

```sql
CREATE TABLE stale_candle_partitions (
    instrument_token          BIGINT NOT NULL CHECK (instrument_token > 0),
    trading_date              DATE NOT NULL,
    timeframe                 VARCHAR(8) NOT NULL,
    first_marked_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_marked_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    correction_count          INTEGER NOT NULL DEFAULT 1,
    status                    VARCHAR(32) NOT NULL DEFAULT 'PENDING_REPROCESS',
    generation                BIGINT NOT NULL DEFAULT 1,
    claimed_generation        BIGINT,
    last_correction_event_id  VARCHAR(128),
    reconciled_at             TIMESTAMPTZ,
    reconciled_by_job_id      UUID REFERENCES dataset_processing_jobs (id),
    PRIMARY KEY (instrument_token, trading_date, timeframe),
    CONSTRAINT stale_candle_partitions_status_check
        CHECK (status IN ('PENDING_REPROCESS', 'REPROCESSING', 'RECONCILED')),
    ...
);
```

`StalePartitionStatus` (`StalePartitionStatus.java`) enumerates exactly
`PENDING_REPROCESS`, `REPROCESSING`, `RECONCILED`.

Note that **this table carries no `MarketSegment` column** — see section 7
for the operational implication of this.

### 4.2 Duplicate-correction-event dedup ledger (rem-4.5)

The original (V23) design deduplicated an incoming `correctionEventId` only
against the single most-recently-recorded `last_correction_event_id` column.
This correctly handled *consecutive* redelivery (A, A) but **not**
*non-consecutive* redelivery (A, B, A): after B is processed,
`last_correction_event_id` becomes `"B"`, so a redelivered `A` no longer
matches it and is misread as a brand-new third correction — incorrectly
double-bumping `generation`/`correction_count`.

The fix is a durable per-key ledger table,
`V26__stale_partition_correction_event_ledger.sql`:

```sql
CREATE TABLE stale_candle_partition_correction_events (
    instrument_token     BIGINT NOT NULL,
    trading_date         DATE NOT NULL,
    timeframe            VARCHAR(8) NOT NULL,
    correction_event_id  VARCHAR(128) NOT NULL,
    received_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (instrument_token, trading_date, timeframe, correction_event_id)
);
```

`JdbcStaleCandlePartitionRepository.upsertMarkStale` rewrites the upsert as a
CTE gating the partition upsert on genuine ledger novelty:

```sql
WITH ins AS (
    INSERT INTO stale_candle_partition_correction_events
        (instrument_token, trading_date, timeframe, correction_event_id)
    VALUES (:instrumentToken, :tradingDate, :timeframe, :correctionEventId)
    ON CONFLICT DO NOTHING
    RETURNING 1
)
INSERT INTO stale_candle_partitions
    (instrument_token, trading_date, timeframe, first_marked_at, last_marked_at,
     correction_count, status, generation, last_correction_event_id)
SELECT :instrumentToken, :tradingDate, :timeframe, now(), now(), 1, 'PENDING_REPROCESS', 1,
       :correctionEventId
WHERE EXISTS (SELECT 1 FROM ins)
ON CONFLICT (instrument_token, trading_date, timeframe) DO UPDATE SET
    last_marked_at = now(),
    correction_count = stale_candle_partitions.correction_count + 1,
    generation = stale_candle_partitions.generation + 1,
    last_correction_event_id = :correctionEventId,
    status = CASE WHEN stale_candle_partitions.status = 'REPROCESSING'
                  THEN 'REPROCESSING' ELSE 'PENDING_REPROCESS' END
```

The `ins` CTE only returns a row when the `(instrument_token, trading_date,
timeframe, correction_event_id)` tuple is genuinely new (`ON CONFLICT DO
NOTHING ... RETURNING 1`); the outer `INSERT ... WHERE EXISTS (SELECT 1 FROM
ins)` only runs at all when that happened. This dedups against the **entire**
per-key event history, not just the last-seen event, so A-B-A is correctly
recognized as a duplicate of A on the third delivery regardless of how many
distinct events (B) were processed in between.

Status transition on a genuinely-new event: if the row is currently
`RECONCILED` or `PENDING_REPROCESS`, status becomes/stays
`PENDING_REPROCESS`; if currently `REPROCESSING`, status is left untouched —
the in-flight job itself owns the transition out of `REPROCESSING` (see 4.3).

### 4.3 Generation-aware reconciliation guard (the "newer correction mid-flight" protection)

This is the mechanism that prevents a stale/older reprocessing job from
marking a partition `RECONCILED` after a newer correction has already landed
on it while it was running.

**Claim** (`JdbcStaleCandlePartitionRepository.transitionToReprocessing`):

```sql
UPDATE stale_candle_partitions SET status = 'REPROCESSING', claimed_generation = generation
WHERE instrument_token = :instrumentToken AND trading_date = :tradingDate AND timeframe = :timeframe
    AND status = 'PENDING_REPROCESS'
RETURNING generation
```

The claiming job captures the `generation` value *at claim time* as its own
local `capturedGeneration` (returned to the caller as `Optional<Long>`,
`empty()` if the row was not `PENDING_REPROCESS` — i.e. lost a concurrent
claim race).

**While reprocessing is in flight**, if a genuinely new correction event
arrives, `upsertMarkStale` (section 4.2) still runs its full `ON CONFLICT DO
UPDATE`, unconditionally incrementing `generation` and `correction_count`
*even while the row is `REPROCESSING`* — it only special-cases `status`
(leaving it `REPROCESSING`, not reopening it to `PENDING_REPROCESS`). This is
what lets the in-flight job detect the race at completion time.

**Completion** (`JdbcStaleCandlePartitionRepository.markReconciled`):

```sql
UPDATE stale_candle_partitions SET status = 'RECONCILED', reconciled_at = now(),
    reconciled_by_job_id = :reconciledByJobId
WHERE instrument_token = :instrumentToken AND trading_date = :tradingDate AND timeframe = :timeframe
    AND status = 'REPROCESSING' AND generation = :expectedGeneration
```

This `UPDATE` only matches (and only returns `true`, meaning `rows > 0`) if
`generation` **still equals** the `expectedGeneration` the job captured at
claim time. If a newer correction advanced `generation` in the interim, the
`WHERE` clause's `generation = :expectedGeneration` predicate fails to match
any row, the update affects 0 rows, and `markReconciled` returns `false`.

`StaleCandlePartitionService.reconcile(...)` (`com.marketdata.historical.dataset.StaleCandlePartitionService`)
wraps this guard explicitly:

```java
public ReconcileOutcome reconcile(long instrumentToken, LocalDate tradingDate, String timeframe,
        long capturedGeneration, UUID reconciledByJobId) {
    if (repository.markReconciled(instrumentToken, tradingDate, timeframe, capturedGeneration,
            reconciledByJobId)) {
        return ReconcileOutcome.RECONCILED;
    }
    return repository.abandonReprocessing(instrumentToken, tradingDate, timeframe)
            ? ReconcileOutcome.STALE_RELEASED_FOR_REPROCESS
            : ReconcileOutcome.NOT_REPROCESSING;
}
```

If `markReconciled` fails (generation mismatch), `reconcile(...)` immediately
calls `abandonReprocessing(...)` — an unconditional
`UPDATE ... SET status = 'PENDING_REPROCESS' WHERE status = 'REPROCESSING'`
— releasing the row back to `PENDING_REPROCESS` **so the newer correction is
never lost**, rather than leaving it stuck `REPROCESSING` or (worse)
`RECONCILED` against stale data. The caller
(`DerivationJobStatusPoller.onFinished`, section 5) is given this outcome via
the `StaleCandlePartitionService.ReconcileOutcome` enum
(`RECONCILED` / `STALE_RELEASED_FOR_REPROCESS` / `NOT_REPROCESSING`) purely
for logging — the next scheduled sweep of `StalePartitionReprocessingScheduler`
will naturally pick the released row back up since it is `PENDING_REPROCESS`
again.

---

## 5. Reprocessing workflow

### 5.1 Claim, submit, link

`StalePartitionReprocessingScheduler.reprocessPendingPartitions`
(`@Scheduled(fixedDelayString = ".../reprocessing.sweep-interval-ms:30000}")`,
`src/main/java/com/marketdata/historical/derivation/StalePartitionReprocessingScheduler.java`)
sweeps `staleCandlePartitionService.findPendingReprocess()` and, per partition
(`reprocessOne`):

1. Resolves the canonical instrument id via
   `canonicalInstrumentIdResolver.resolve(liveMarketDataProvider.current(), partition.instrumentToken())`.
   An unresolved mapping is **not an error** — it logs a warning and leaves the
   partition `PENDING_REPROCESS` untouched for the next sweep (consistent with
   `CanonicalInstrumentIdResolver`'s "miss is not an error" contract, rem-4.2).
2. Calls `staleCandlePartitionService.beginReprocessing(...)`. An empty
   `Optional` (lost a concurrent claim, or no longer pending) silently returns
   — no log, no error, just nothing to do.
3. On a successful claim, calls
   `orchestrationService.submitDerivationBatch(List.of(canonicalInstrumentId), provider, tradingDate, tradingDate, defaultSegment, ALL_TARGET_TIMEFRAME_CODES)`
   where `ALL_TARGET_TIMEFRAME_CODES = List.of("3m", "5m", "10m", "15m", "30m", "1h", "1d")`
   — every derived timeframe is reprocessed together as one unit from the
   corrected 1m data, not independently.
4. On success, persists a reverse-lookup link row via
   `linkRepository.insert(job.id(), instrumentToken, tradingDate, timeframe, claimedGeneration)`.
5. On a submission-time failure (`RuntimeException` from
   `submitDerivationBatch`, not a later Flink-side failure), immediately calls
   `staleCandlePartitionService.abandonReprocessing(...)` to release the claim
   so the **next sweep retries** rather than leaving the partition stuck
   `REPROCESSING` with no job ever actually submitted.

### 5.2 Reverse-lookup link table

`stale_partition_reprocessing_jobs` (`V27__stale_partition_reprocessing_jobs.sql`):

```sql
CREATE TABLE stale_partition_reprocessing_jobs (
    processing_job_id   UUID PRIMARY KEY REFERENCES dataset_processing_jobs (id),
    instrument_token    BIGINT NOT NULL CHECK (instrument_token > 0),
    trading_date        DATE NOT NULL,
    timeframe           VARCHAR(8) NOT NULL,
    claimed_generation  BIGINT NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX stale_partition_reprocessing_jobs_partition_idx
    ON stale_partition_reprocessing_jobs (instrument_token, trading_date, timeframe);
```

Primary-keyed by `processing_job_id`, not the partition key: **one row per
reprocessing attempt**, not one row per partition. If a partition is abandoned
and reclaimed (e.g. after a newer correction invalidated a prior attempt), each
attempt gets its own row — a full audit trail of every reprocessing attempt,
not only the most recent one. `JdbcStalePartitionReprocessingLinkRepository`
implements straightforward insert/`findByProcessingJobId` against this table.

### 5.3 Terminal-state reconciliation (`DerivationJobStatusPoller`)

`DerivationJobStatusPoller.pollRunningDerivationJobs`
(`@Scheduled(fixedDelayString = ".../flink.poll-interval-ms:15000}")`,
`src/main/java/com/marketdata/historical/derivation/DerivationJobStatusPoller.java`)
polls every `TIMEFRAME_DERIVATION` job still `RUNNING` with a recorded
`flink_job_id`, independent of the correction-reconciliation feature (it also
handles ordinary, non-correction-triggered derivation jobs) — `onFinished`/
`onTerminalFailure` additionally look up `stalePartitionLinkRepository.findByProcessingJobId(job.id())`
and, only if a link exists:

- **`FINISHED`** → `onFinished` first records the produced Iceberg snapshot id
  (`IcebergSnapshotInspectorClient`) and completes the job, then calls
  `staleCandlePartitionService.reconcile(link.instrumentToken(), link.tradingDate(),
  link.timeframe(), link.claimedGeneration(), job.id())` — the generation-guard
  from section 4.3.
- **`FAILED` / `CANCELED`** → `onTerminalFailure` marks the
  `dataset_processing_jobs` row `FAILED` and calls
  `staleCandlePartitionService.abandonReprocessing(...)` unconditionally (no
  generation check needed for a failure — a failed job never gets to claim
  authoritative completion), so a Flink-side failure doesn't leave the
  partition stuck `REPROCESSING` forever.
- **`NOT_FOUND`** → left `RUNNING` for manual/operator reconciliation; the
  JobManager "forgetting" a job id is treated as an anomaly, not an automatic
  failure, since the job may in fact have committed successfully before being
  evicted from Flink's in-memory job history.

---

## 6. Worked examples

### 6.1 Non-consecutive duplicate correction (A, B, A)

**Test**: `DatasetProcessingFoundationPostgresTest.nonConsecutiveDuplicateDeliveryABAIsCorrectlyRecognizedAsADuplicateOfA`
(`src/test/java/com/marketdata/historical/dataset/DatasetProcessingFoundationPostgresTest.java`, lines 547-569).

Scenario, reproduced from the actual test body:

```java
stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-A");
stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-B");
// afterAB: generation == 2, correction_count == 2

stalePartitionService.markStale(256265, LocalDate.of(2024, 1, 15), "1m", "evt-A"); // redelivered A
// afterABA: generation == 2 (unchanged), correction_count == 2 (unchanged),
// lastMarkedAt unchanged (true no-op), and exactly 2 rows exist in
// stale_candle_partition_correction_events (not 3).
```

Assertions confirm `generation`/`correction_count` do **not** advance a third
time and `last_marked_at` is bit-for-bit unchanged — i.e. the redelivered `A`
is a true no-op, even though a distinct event `B` was durably processed
between the two deliveries of `A`. This is the exact bug rem-4.5 fixed: the
pre-V26 design compared only against the single `last_correction_event_id`
column (which by this point held `"B"`), so a redelivered `A` would have
looked like a brand-new third correction.

### 6.2 Concurrent corrections arriving during reprocessing

**Test**: `DatasetProcessingFoundationPostgresTest.concurrentCorrectionsArrivingDuringReprocessingAreAllDurablyDedupedWithoutLosingAGeneration`
(same file, lines 571-610).

Scenario: seed one correction (`evt-seed`), claim the partition for
reprocessing (capturing `claimed = generation` at that point), then fire two
**genuinely distinct** corrections (`evt-concurrent-x`, `evt-concurrent-y`)
concurrently from two threads (synchronized via a `CountDownLatch` so both
race against the same row) while the partition is still `REPROCESSING`.
Assertions:

- `correction_count == 3` — seed + both concurrent corrections, all three
  durably counted with no lost update.
- `status` is still `REPROCESSING` — concurrent `markStale` calls never
  regress/overwrite the in-flight status.
- `generation > claimed + 1` — both concurrent corrections advanced the
  generation past the claimed baseline.
- Calling `reconcile(..., claimed, ...)` with the **stale captured
  generation** returns `STALE_RELEASED_FOR_REPROCESS`, not `RECONCILED` — i.e.
  the generation guard correctly refuses to mark the partition reconciled
  against outdated knowledge and releases it back to `PENDING_REPROCESS`
  instead, so the two concurrent corrections are not lost.

### 6.3 Authoritative selection: highest-sequence-wins and conflicting-equal-sequence rejection

**Tests**: `IcebergRowDeltaWriterTest` (`flink-datalake/src/test/java/com/marketdata/datalake/iceberg/IcebergRowDeltaWriterTest.java`).

- `replaceSelectsHighestSequenceCandidateWithinOneBatch` (lines 175-192):
  passes a lower-sequence (`seq=0`, `close=100.0000`) and higher-sequence
  (`seq=2`, `close=102.2500`) candidate for the same key, with the lower one
  listed *first* in the input list (deliberately, to prove input order has no
  effect). After `replace(...)`, exactly one row survives with `close =
  102.2500` and `archive_sequence = 2`.
- `replaceThrowsAmbiguityExceptionForConflictingEqualSequenceRows` (lines
  194-208): two candidates share the same key and `sequence=5` but differ in
  `close` (`100.0000` vs `111.0000`) — `replace(...)` throws
  `AuthoritativeCandleAmbiguityException` with a message containing
  `"archive_sequence=5"`.
- `replaceThrowsAmbiguityExceptionForCrossProviderConflictAtSameSequence`
  (lines 210-223): two candidates resolve to the same canonical key but carry
  `provider = "KITE"` vs. `provider = "OTHER_BROKER"`, tied at
  `sequence=1` — also throws `AuthoritativeCandleAmbiguityException`.
- `replaceDropsStaleCandidateAgainstAlreadyCommittedAndIsANoOp` (lines
  225-247): commits an authoritative row at `sequence=5`, then attempts to
  `replace` with a stale candidate at `sequence=2` for the same key. The
  snapshot id is unchanged after the second call (no commit happened at all)
  and the originally-committed row survives untouched.

### 6.4 Concurrent writers converging under commit-conflict retry

**Test**: `IcebergRowDeltaWriterTest.replaceUnderConcurrentWritersForTheSameKeyConvergesOnTheHighestSequenceWithoutCorruption`
(lines 322-366) — the real (not mocked) 2-thread concurrency test referenced
by rem-4.4.

Scenario: seed a committed row (`sequence=0`), then launch two threads
concurrently via an `ExecutorService` + `CountDownLatch`, one calling
`replace(table, List.of(lowerSequenceCandidate))` (`sequence=1`,
`close=9.0000`), the other `replace(table, List.of(higherSequenceCandidate))`
(`sequence=2`, `close=99.0000`), both racing against the same equality key.
Assertions: **neither thread's call throws** (a resolvable conflicting commit
must be transparently retried per rem-4.4's bounded-retry design, never
surfaced as a failure for a resolvable race); after both complete, exactly one
row survives for the key, with `archive_sequence = 2` and `close = 99.0000` —
the writer that committed second, after refreshing and re-running selection
against the just-committed first writer's state via `dropStaleAgainstCommitted`,
correctly determines its own row is authoritative (or, depending on actual
commit interleaving, is itself dropped as stale) regardless of which thread's
Iceberg commit physically landed first.

---

## 7. Known issues / gaps worth flagging

Each item below is taken directly from the execution tracker's own explicit
caveats (`docs/archive/service-1-phase5/EXECUTION_TRACKER.md`, rows `rem-4.3`,
`p53-iceberg-maintenance`, `p55-timeframe-derivation`), not inferred.

- **`IcebergRowDeltaWriter`'s selection logic is still "not wired into any
  production consumer"** as of rem-4.3's own note (it is reused by
  `DerivationTaskProcessor`/`DatasetDerivationJob` in Batch 5.2, but the
  tracker's rem-4.3 row itself flags this as still open at that point in the
  codebase's history — verify against the latest `p52-derivation-job`/
  `p53-iceberg-maintenance` rows before assuming full end-to-end wiring is
  runtime-proven in your environment). *Implication*: confirm the specific
  Flink job actually running in your deployment is the updated
  `DatasetDerivationJob` path before assuming authoritative selection is
  active for your environment.
- **`CandleCorrectionReconciliationConsumer` has never been runtime-verified
  against a real Docker Kafka/Flink cluster** — it is covered only by direct
  unit invocation (`CandleCorrectionReconciliationConsumerTest`), consistent
  with this module's existing lightweight-unit-test convention for Kafka
  consumers. *Implication*: the actual `@KafkaListener` wiring
  (`correctionReconciliationContainerFactory`, manual-ack semantics,
  deserialization error handling) has only been proven at the unit level; a
  first-time production rollout should be watched closely for consumer-group
  startup/rebalance issues that a unit test cannot catch.
- **Scheduler hardcodes one default `MarketSegment`** — `stale_candle_partitions`
  carries no segment column, so `StalePartitionReprocessingScheduler` uses one
  configurable default (`marketdata.historical.derivation.reprocessing.default-segment`,
  default `NSE_EQUITY`) for every instrument rather than a true per-instrument
  segment lookup. *Implication*: if/when a second segment (e.g. a different
  exchange with its own trading calendar) is onboarded to live correction
  processing, every stale partition for that segment will be reprocessed
  against the wrong segment's trading calendar unless this scheduler is
  revisited first.
- **The specific real-Flink-cluster runtime pass that reached `FINISHED` used
  an instrument/date with zero archived 1m source data** (per
  `p55-timeframe-derivation`), exercising only the empty-result/no-commit path
  of `IcebergRowDeltaWriter.replace` against real infrastructure, not a
  populated multi-timeframe derivation with real OHLCV output. *Implication*:
  authoritative selection and the RowDelta equality-delete+append mechanism
  are runtime-proven against a real Iceberg/Garage S3 backend only for the
  "nothing to write" branch; a populated-data production run should be
  monitored as the first real end-to-end proof of the write path against live
  infrastructure.
- **The Spring-side orchestration path
  (`FlinkRestClient`/`DerivationOrchestrationService`/`DerivationJobStatusPoller`)
  was not itself exercised against the live Flink cluster** in the most recent
  runtime pass — only the Flink CLI submission path was (a different HTTP
  client hitting the same REST API). *Implication*: do not assume the
  `StalePartitionReprocessingScheduler → DerivationOrchestrationService →
  FlinkRestClient` submission chain is runtime-proven end-to-end; it is
  code-level/unit verified only as of that pass.
- **`CandleCorrectionOutboxPostgresTest`'s Flyway baseline had to be moved**
  from V24 to V18 once V27's `stale_partition_reprocessing_jobs` FK to
  `dataset_processing_jobs` (V20) was added, because the prior baseline
  skipped V19/V20 for real test execution. *Implication*: if you add further
  migrations with FKs into tables established by V19/V20, check this same
  class of baseline-skew issue in any test that baselines Flyway partway
  through the chain, not just this one file.
- **Postgres-layer upsert guards tightened (Part 1 remediation, `KI-38`)** —
  this section documents the *Iceberg/Flink-side* authoritative selection
  (`IcebergRowDeltaWriter`). A separate, earlier-stage guard exists on the
  *Postgres* `market_candles_1m` upsert path (`JdbcCandleRepository.upsertBatch`,
  `JdbcHistoricalBackfillRepository.batchUpsertHistoricalCandles`), protecting
  against the same class of cross-instrument identity collision before a row
  ever reaches the archive/Iceberg pipeline. That guard originally trusted
  "existing row is LIVE" (live path) or "`source_provider` matches" (historical
  path) as sufficient proof of same-instrument identity, with no check that
  resolved canonical ids actually agreed — a reused/expired provider token
  could silently overwrite a different instrument's data even when the
  provider/LIVE-flag superficially matched. Both guards now additionally
  require resolved canonical ids to agree before allowing an overwrite, and
  every rejected write is durably recorded in `candle_identity_conflicts`
  (`V32`, via `CandleIdentityConflictRepository`) rather than only
  WARN-logged. See `KI-38`/`KI-39` in `KNOWN_ISSUES.md` for the full before/
  after description.
- **Postgres-layer live-candle upsert guard extended for correction ordering
  (Batch 2 / R1.15, `KI-45`)** — the canonical-id-agreement check above still
  allowed a *stale replay of the original (pre-correction) live candle* to
  overwrite an already-corrected row, because both rows pass the "LIVE and
  canonical identity matches" check regardless of which one actually
  represents the authoritative current observation. `JdbcCandleRepository
  .upsertBatch()`'s WHERE guard now additionally requires
  `market_candles_1m.correction_sequence = 0` in both branches, so it never
  overwrites a row `CandleCorrectionEngine` has already revised. A rejected
  write whose existing row already has `correction_sequence > 0` is now
  classified via `CandleMetricsRecorder.recordStaleReplayAfterCorrection()`
  (a distinct, expected replay scenario) rather than being durably recorded in
  `candle_identity_conflicts` as if it were a genuine cross-provider conflict.

---

## 8. Source files inspected

Main Spring module:
- `src/main/java/com/marketdata/candle/correction/CandleCorrectionEngine.java`
- `src/main/java/com/marketdata/candle/correction/CandleCorrectionPublishingListener.java`
- `src/main/java/com/marketdata/candle/correction/outbox/CandleCorrectionOutboxDispatcher.java`
- `src/main/java/com/marketdata/candle/correction/outbox/CandleCorrectionOutboxEntry.java`
- `src/main/java/com/marketdata/candle/correction/outbox/CandleCorrectionOutboxRepository.java`
- `src/main/java/com/marketdata/candle/correction/outbox/JdbcCandleCorrectionOutboxRepository.java`
- `src/main/java/com/marketdata/candle/model/CandleCorrectionRecord.java`
- `src/main/java/com/marketdata/publishing/kafka/KafkaCandleCorrectionEventPublisher.java`
- `src/main/java/com/marketdata/historical/derivation/CandleCorrectionReconciliationConsumer.java`
- `src/main/java/com/marketdata/historical/derivation/StalePartitionReprocessingScheduler.java`
- `src/main/java/com/marketdata/historical/derivation/StalePartitionReprocessingLinkRepository.java`
- `src/main/java/com/marketdata/historical/derivation/JdbcStalePartitionReprocessingLinkRepository.java`
- `src/main/java/com/marketdata/historical/derivation/DerivationJobStatusPoller.java`
- `src/main/java/com/marketdata/historical/derivation/DerivationSessionBoundaryResolver.java`
- `src/main/java/com/marketdata/historical/derivation/DerivationOrchestrationService.java` (method signature only)
- `src/main/java/com/marketdata/historical/dataset/StaleCandlePartition.java`
- `src/main/java/com/marketdata/historical/dataset/StalePartitionStatus.java`
- `src/main/java/com/marketdata/historical/dataset/StaleCandlePartitionService.java`
- `src/main/java/com/marketdata/historical/dataset/StaleCandlePartitionRepository.java`
- `src/main/java/com/marketdata/historical/dataset/JdbcStaleCandlePartitionRepository.java`
- `src/main/java/com/marketdata/historical/observability/StalePartitionBacklogMetrics.java`

flink-datalake module:
- `flink-datalake/src/main/java/com/marketdata/datalake/iceberg/IcebergRowDeltaWriter.java`
- `flink-datalake/src/main/java/com/marketdata/datalake/iceberg/AuthoritativeCandleAmbiguityException.java`
- `flink-datalake/src/main/java/com/marketdata/datalake/iceberg/HistoricalCandleIcebergSchema.java`

Flyway migrations:
- `src/main/resources/db/migration/V23__stale_candle_partitions.sql`
- `src/main/resources/db/migration/V25__candle_correction_outbox.sql`
- `src/main/resources/db/migration/V26__stale_partition_correction_event_ledger.sql`
- `src/main/resources/db/migration/V27__stale_partition_reprocessing_jobs.sql`

Tests:
- `src/test/java/com/marketdata/historical/dataset/DatasetProcessingFoundationPostgresTest.java`
  (`nonConsecutiveDuplicateDeliveryABAIsCorrectlyRecognizedAsADuplicateOfA`,
  `concurrentCorrectionsArrivingDuringReprocessingAreAllDurablyDedupedWithoutLosingAGeneration`)
- `flink-datalake/src/test/java/com/marketdata/datalake/iceberg/IcebergRowDeltaWriterTest.java`
  (`replaceSelectsHighestSequenceCandidateWithinOneBatch`,
  `replaceThrowsAmbiguityExceptionForConflictingEqualSequenceRows`,
  `replaceThrowsAmbiguityExceptionForCrossProviderConflictAtSameSequence`,
  `replaceDropsStaleCandidateAgainstAlreadyCommittedAndIsANoOp`,
  `replaceUnderConcurrentWritersForTheSameKeyConvergesOnTheHighestSequenceWithoutCorruption`)

Background context (prior session findings, re-verified against current code
where cited above):
- `docs/archive/service-1-phase5/TIMEFRAME_AND_CORRECTION_SEMANTICS.md` (Part 2)
- `docs/archive/service-1-phase5/EXECUTION_TRACKER.md` (rows `rem-4.1`, `rem-4.2` (referenced),
  `rem-4.3`, `rem-4.4`, `rem-4.5`, `p52-flink-orchestration`,
  `p53-iceberg-maintenance`, `p55-timeframe-derivation`)
