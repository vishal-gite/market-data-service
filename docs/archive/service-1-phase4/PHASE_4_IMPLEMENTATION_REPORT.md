# Phase 4 — Implementation Report (Batches 4.1–4.3 + 4.3 Reliability Follow-up)

## Scope delivered

This report covers the three Phase 4 batches that were implementable in this sandbox without live Docker/Flink/TimescaleDB/Kafka access: **4.1 (instrument master snapshot archival)**, **4.2 (coverage ledger job-completion wiring)**, and **4.3 (dataset manifest schema extension + auto-publish hook)**, plus a subsequent **Phase 4.3 Reliability & Correctness Completion** follow-up that closes two gaps left open by the initial 4.3 implementation. All are DONE and regression-verified. Batches 4.4 and 4.5 are operational-verification-only tasks against already-complete code and are documented separately as pending runtime validation. Batch 4.6 remains deferred pending explicit approval, as required by the roadmap.

## Batch 4.1 — Instrument Master Snapshot Archival

- **Problem closed:** no durable, point-in-time record of provider instrument-master state existed; only the live mapping tables were kept, which are overwritten on each sync.
- **Design:** new additive table `provider_instrument_master_snapshots`, written by a new repository, invoked from the existing `ProviderInstrumentMappingSyncScheduler` alongside (not replacing) the existing sync logic.
- **Compatibility:** fully additive; no existing mapping-table behavior changed; Dhan/Angel activation policy untouched.

## Batch 4.2 — Coverage Ledger Job-Completion Wiring + Timeframe Generalization

- **Problem closed:** `historical_coverage_ledger` was only updated by a weekly reconciliation scheduler, so it lagged real backfill job outcomes and only covered 1m candles.
- **Design:** `BackfillWorker` now upserts ledger rows synchronously on job completion (COMPLETE/PARTIAL/FAILED), sharing the same upsert key as the existing scheduled writer so the two writers cannot create duplicate/conflicting rows. Timeframe filter generalized beyond 1m.
- **Compatibility:** weekly scheduler retained unchanged as a safety net for live-ingestion coverage that never went through a backfill job.

## Batch 4.3 — Dataset Manifest Schema Extension + Auto-Publish Hook

- **Problem closed:** manifests lacked a schema version marker and any machine-readable summary of known data gaps; publishing required a manual API call after every job.
- **Design:**
  - Added `schemaVersion` (static `CURRENT_SCHEMA_VERSION = 1` constant) and `missingDataSummary` (`List<DatasetManifestGap>`, sourced from the Batch 4.2 coverage ledger via `HistoricalCoverageGapDetectionService.findGaps(...)`) to `DatasetManifest`.
  - Added an auto-publish hook in `BackfillWorker` that builds and publishes a manifest on every terminal job state (COMPLETED/PARTIALLY_FAILED/FAILED/CANCELLED), reusing the existing `DatasetManifestService`/`KafkaDatasetManifestEventPublisher` — no duplicate publish logic. The pre-existing manual `POST /jobs/{jobId}/manifest/publish` endpoint is unchanged and remains available.
  - **Architectural fix required:** injecting `DatasetManifestService` into `BackfillTaskCoordinator`/`BackfillWorker` would have created a circular Spring bean dependency, because `DatasetManifestService` previously depended on `HistoricalDataService`, which itself depends on `BackfillTaskCoordinator`. Resolved by rewiring `DatasetManifestService` to depend directly on `HistoricalBackfillRepository` (the same repository `HistoricalDataServiceImpl` reads from), which has no dependency back toward `BackfillTaskCoordinator`. A new shared helper, `BackfillAuditRecordFactory`, keeps the audit-record assembly logic identical between `HistoricalDataServiceImpl.getReconciliation()` and `DatasetManifestService.buildManifest()`.
  - **Deliberately not implemented** (per master-prompt "do not fabricate" rule and because no manifest persistence layer exists to version against): `icebergSnapshotId`, `instrumentMasterVersion`, `tradingSessionsCovered`, `retryLineage`, and manifest version increment. These require either a persisted manifest store or data this platform does not yet capture; documented in `DatasetManifest`'s Javadoc.
- **Compatibility:** all new collaborators are nullable and injected via new constructor overloads; every pre-existing constructor/call site is preserved. `missingDataSummary` computation never throws — on any lookup failure it logs and returns an empty list rather than failing the job or omitting the manifest.

## Phase 4.3 Reliability & Correctness Completion (follow-up)

A dedicated follow-up pass closing two specific gaps left open by the initial Batch 4.3 implementation above, without reopening Batch 4.1/4.2/4.3 scope, starting Batch 4.4-4.6, or starting Phase 5.

### Root cause — Fix A (missing-data ambiguity)

`DatasetManifestService.missingDataSummary(job)` returned `List.of()` both when `coverageService` was `null` (not wired) **and** when `coverageService.findGaps(...)` threw. A consumer reading an empty `missingDataSummary` therefore could not tell "coverage was checked and is genuinely clean" from "we have no idea, the check itself failed" — a real correctness gap for anything that treats an empty summary as a completeness signal.

### Root cause — Fix B (publication reliability)

`BackfillWorker.publishManifestSafely()` and `HistoricalController.publishManifest()` each independently built a manifest and called `KafkaDatasetManifestEventPublisher.publish(manifest)` fire-and-forget: no persisted publication intent, no record of success/failure, no retry, and no protection against the same logical manifest outcome being published twice (e.g. auto-publish on completion followed by a manual re-publish call, or the same terminal state being reached twice due to a duplicate event). `DatasetManifestEventFactory.envelope()` additionally assigned a random `eventId` per call, so even if a consumer wanted to deduplicate, repeated publishes of the "same" manifest had no stable identity to key on. There was no outbox or durable retry mechanism anywhere in the codebase for this path (confirmed by inspection — the only precedent, `HistoricalArchiveSpooler`/`HistoricalArchiveSpoolReplayEngine`, is a disk-spool-and-replay pattern used for the unrelated data-lake archive topic).

### Design decisions

- **Fix A:** new enum `MissingDataEvaluationStatus { EVALUATED, UNAVAILABLE }` and a new `DatasetManifest.missingDataEvaluationStatus` field, placed immediately before `missingDataSummary` in the record. `CURRENT_SCHEMA_VERSION` bumped `1 → 2` — a genuine shape change, not a publish-retry artifact (the distinction the task explicitly required). `missingDataSummary()` was refactored into a private `MissingDataEvaluation(status, gaps)` helper: `UNAVAILABLE` when `coverageService == null` or the lookup throws; `EVALUATED` (with the real list, possibly empty) otherwise. Consumers must check `missingDataEvaluationStatus == EVALUATED` before treating an empty `missingDataSummary` as "no gaps."
- **Fix B — new DB-backed outbox over the existing disk-spool pattern:** deduplication needs an atomically-enforceable identity (`PRIMARY KEY`/`ON CONFLICT`), which a flat-file spool cannot provide cleanly. A new additive table, `dataset_manifest_publications` (migration `V18`), was added instead — the same proportion of new infrastructure as the pre-existing `historical_coverage_ledger`/`provider_instrument_master_snapshots` tables, not a new microservice or framework.
- **Logical publication identity is `(job_id, dataset_version, completeness_status)`, deliberately not `job_id` alone.** A resumed job can legitimately reach more than one terminal `completenessStatus` over its lifetime (e.g. `PARTIAL` after the first attempt, then `COMPLETE` after an operator resume) — each distinct outcome is a genuinely new logical publication worth its own row. Repeated attempts for the *same* outcome (a Kafka retry, or the manual endpoint called after auto-publish already succeeded) reuse the same row and are recognized as duplicates once that row is `PUBLISHED`.
- **`DatasetManifestService.publishReliably(UUID jobId)`** is now the single entry point for both the automatic (`BackfillWorker`) and manual (`HistoricalController`) publish paths, so they can never diverge in assembly or dedup rules:
  1. Build the manifest fresh from current job/coverage state (never a stored snapshot — consistent with "never fabricate, always project current truth").
  2. Look up the publication row for this logical identity; if already `PUBLISHED`, skip and return `ALREADY_PUBLISHED` (no Kafka send).
  3. Otherwise, `recordAttempt(...)` (atomic upsert: insert `PENDING` attempt 1, or increment `attempt_count` and reset to `PENDING` if the previous attempt wasn't `PUBLISHED`) **before** calling the Kafka publisher.
  4. Attach an async `whenComplete` callback to the returned futures that marks the row `PUBLISHED` or `FAILED` once the broker acknowledges (or fails) — never blocks the caller, and never lets a publication-repository write failure inside the callback propagate anywhere (wrapped in its own try/catch, logged).
  5. Never throws: any unexpected failure (including manifest-build failure) is caught, logged, and reflected only in the returned `DatasetManifestPublicationOutcome` (`PUBLISH_ATTEMPTED` / `ALREADY_PUBLISHED` / `NOT_CONFIGURED` / `ERROR`) — this is what guarantees Kafka publication problems can never flip a backfill job's own persisted outcome.
- **`DatasetManifestPublicationRecoveryScheduler`** (new `@Scheduled` component, `@Value`-configured interval/max-attempts/retry-delay following the project's existing convention, e.g. `HistoricalCoverageGapDetectionScheduler`) periodically queries `findRetryable(maxAttempts, olderThan)` and calls `DatasetManifestService.retryPublication(jobId)` (package-private, rebuilds the manifest fresh) for each row still `PENDING`/`FAILED` and below the attempt cap, aged past `retryDelaySeconds` so an attempt still genuinely in flight is never retried concurrently with itself.
- **Deterministic Kafka `eventId`:** `DatasetManifestEventFactory.envelope()` now derives `eventId` via `UUID.nameUUIDFromBytes((datasetId + '|' + datasetVersion + '|' + eventType).getBytes(UTF_8))` instead of `UUID.randomUUID()`. A retried publication for the same logical outcome now produces the *same* `eventId` every time, giving Kafka consumers a stable dedup key. This does **not** by itself make delivery exactly-once — delivery remains at-least-once; it only makes consumer-side dedup possible where it previously wasn't.
- **Constructor-arity simplification:** since `DatasetManifestService` now owns Kafka publication internally, `KafkaDatasetManifestEventPublisher` was removed as a *direct* dependency of `BackfillTaskCoordinator` (9→8 constructor params) and `HistoricalController` (6→5 constructor params); both now pass through only `DatasetManifestService`. Verified safe: neither class is directly constructed by any existing test (both are only exercised via Mockito mocks). `BackfillWorker`'s constructor arity was deliberately left unchanged to minimize churn across its many existing test call sites — `manifestEventPublisher` remains a field there for source/binary compatibility but is no longer consulted directly; `publishManifestSafely()` now delegates entirely to `datasetManifestService.publishReliably(jobId)`.

### Files changed / added

**Modified:** `DatasetManifest.java` (new field, `CURRENT_SCHEMA_VERSION` 1→2), `DatasetManifestService.java` (evaluation-status refactor + `publishReliably`/`retryPublication`, new nullable constructor overload), `DatasetManifestEventFactory.java` (deterministic `eventId`), `BackfillWorker.java` (`publishManifestSafely()` delegates to `publishReliably`), `BackfillTaskCoordinator.java` (dropped direct `KafkaDatasetManifestEventPublisher` dependency), `HistoricalController.java` (dropped direct `KafkaDatasetManifestEventPublisher` dependency; manual publish endpoint now calls `publishReliably`).

**Added:** `MissingDataEvaluationStatus.java`, `DatasetManifestPublicationStatus.java`, `DatasetManifestPublicationOutcome.java`, `DatasetManifestPublicationRecord.java`, `DatasetManifestPublicationRepository.java`, `JdbcDatasetManifestPublicationRepository.java`, `DatasetManifestPublicationRecoveryScheduler.java`, migration `V18__dataset_manifest_publications.sql` (additive: new table + partial retry index; no existing table modified).

### Failure and recovery behavior

| Scenario | Behavior |
|---|---|
| Kafka unavailable during publication | `recordAttempt` already persisted `PENDING` before the send; the send's future completes exceptionally, the row is marked `FAILED` with the error message. Recovery scheduler retries it later. |
| App restarts before publication completes | The row is left `PENDING` (attempt was recorded, ack never arrived). Recovery scheduler picks it up once `retryDelaySeconds` has elapsed, since nothing is "in flight" across a restart. |
| Same terminal event processed multiple times | `recordAttempt`'s upsert is keyed on the logical identity; a second attempt for the *same* `(job, version, status)` increments `attempt_count` rather than creating a new row, and is skipped entirely (`ALREADY_PUBLISHED`) once the row reaches `PUBLISHED`. |
| Job resumed/retried, reaching a different terminal outcome | Treated as a new logical publication (different `completeness_status` in the key) — intentional, documented limitation, not a bug: each genuinely distinct outcome is worth its own record. |
| Manual publish called after auto-publish already succeeded | Same dedup path: `find()` sees `PUBLISHED`, returns `ALREADY_PUBLISHED`, no re-send. |
| Kafka publication fails entirely | Never affects the backfill job's own persisted `BackfillJobState` — `publishReliably`/`publishManifestSafely` never throw past their own boundary. |

### Idempotency guarantees and their limitations

- **Guaranteed:** no duplicate logical publication row is ever created for the same `(job_id, dataset_version, completeness_status)`; once `PUBLISHED`, that outcome is never re-sent by either path.
- **Guaranteed:** manifest-publication failure (durable or transient) never converts a successful backfill ingestion job into a failed one.
- **Not guaranteed — documented, not hidden:** delivery is at-least-once, not exactly-once. If the Kafka send fully succeeds but the JVM crashes before the `markPublished` write lands, the recovery scheduler will retry and re-send the same (now deterministic-`eventId`) events; consumers must already tolerate Kafka redelivery/dedup by `eventId`. A resumed job producing a different terminal outcome than its prior attempt is treated as a new logical publication by design, not deduplicated against the earlier one.

### Regression results

Full suite: **506/506 passed, 0 failures, 0 errors, 1 pre-existing skip.** New test classes: `JdbcDatasetManifestPublicationRepositoryPostgresTest` (6 tests; aborts at `@BeforeAll` with 0 tests run — Docker unavailable in this sandbox, same pattern as the pre-existing `JdbcCoverageLedgerRepositoryPostgresTest`), `DatasetManifestPublicationRecoverySchedulerTest` (3 tests, mock-based, passing). `DatasetManifestServiceTest` grew from 4 to 10 tests; `DatasetManifestEventFactoryTest` from 3 to 4; `BackfillWorkerTest`'s 4 auto-publish tests were rewritten (count unchanged at 12) to assert `publishReliably` delegation instead of direct publisher interaction.

### Runtime validation not performed

Docker is unreachable in this sandbox, so the following were **not** live-verified (only unit/mock-verified):
- Actual Kafka broker outage causing a real send failure and real recovery-scheduler retry against a live broker.
- Actual application restart recovering a `PENDING` row against a live Postgres instance.
- `JdbcDatasetManifestPublicationRepositoryPostgresTest`'s real-SQL assertions (upsert-on-conflict semantics, partial index, retryable-row query) against a real Postgres container.

See `PHASE_4_RUNTIME_VALIDATION_PENDING.md` for the consolidated list alongside Batches 4.4/4.5.

## Test evidence

Full regression after Batches 4.1-4.3: **497/497 passed, 1 pre-existing skip** (main project; `flink-datalake` module unaffected, not re-run since no files in that module changed). After the Phase 4.3 reliability follow-up: **506/506 passed, 0 failures, 0 errors, 1 pre-existing skip** — see the follow-up section above for the new-test breakdown. See `PHASE_4_IMPLEMENTATION_TRACKER.md` for the full per-batch test breakdown.

## What remains

- **Batch 4.4 / 4.5:** code-complete from Phase 3/earlier Phase 4 work; require a live Docker/Flink/Garage/TimescaleDB stack to confirm operationally. See `PHASE_4_RUNTIME_VALIDATION_PENDING.md`.
- **Batch 4.6:** explicitly deferred pending separate approval; not started, not scoped for further action without it.
