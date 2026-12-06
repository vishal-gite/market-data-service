# Phase 4 — Implementation Tracker

Status of each batch defined in `PHASE_4_IMPLEMENTATION_ROADMAP.md`, as actually executed in this sandbox.

| Batch | Title | Status | Notes |
|---|---|---|---|
| 4.1 | Instrument Master Point-in-Time Snapshot Archival | **DONE** | Additive migration + snapshot writer wired into existing provider sync schedulers. |
| 4.2 | Coverage Ledger Job-Completion Wiring + Timeframe Generalization | **DONE** | `BackfillWorker` now writes ledger rows synchronously on job completion; weekly scheduler retained unchanged as a safety net. |
| 4.3 | Dataset Manifest Schema Extension + Auto-Publish Hook | **DONE** | `schemaVersion` + `missingDataSummary` added; auto-publish hook fires on every terminal job state, reusing the existing manual publish path. Version-increment, `icebergSnapshotId`, `instrumentMasterVersion`, `tradingSessionsCovered` and `retryLineage` remain explicitly deferred — no persistence layer for manifests exists, so "version increment" has no state to increment against; fabricating these fields was out of scope per master-prompt "do not fabricate" rule. |
| 4.3-followup | Dataset Manifest Reliability & Correctness Completion | **DONE** | Fixes the two gaps the initial 4.3 implementation left open: (A) an unavailable/failed coverage lookup could not be distinguished from "no gaps found" in `missingDataSummary`; (B) automatic/manual manifest publication had no durable retry, restart recovery, or dedup. See the dedicated section below and `PHASE_4_IMPLEMENTATION_REPORT.md` §"Phase 4.3 Reliability & Correctness Completion" for full detail. |
| 4.4 | Iceberg Compaction Operationalization | **PENDING RUNTIME VALIDATION** | No code gap — requires a live Flink/Iceberg/Garage stack to confirm scheduling and small-file stabilization. Docker daemon is unreachable in this sandbox. See `PHASE_4_RUNTIME_VALIDATION_PENDING.md`. |
| 4.5 | TimescaleDB Compression/Retention Policy Operational Verification | **PENDING RUNTIME VALIDATION** | V15 migration already exists (from Phase 3 R11); verification requires a live TimescaleDB instance. Docker daemon is unreachable in this sandbox. See `PHASE_4_RUNTIME_VALIDATION_PENDING.md`. |
| 4.6 | Live-Forward Microstructure Capture | **DEFERRED (explicit approval required)** | Not started, per roadmap and master-prompt §6/§9. No implementation attempted. |

## Test evidence summary

| Batch | New/changed tests | Result |
|---|---|---|
| 4.1 | Snapshot repository + scheduler tests | All passing (see Batch 4.1 tracker entry for exact file list) |
| 4.2 | `BackfillWorkerTest` (+coverage-ledger assertions), `HistoricalCoverageGapDetectionSchedulerTest`, `HistoricalCoverageGapDetectionServiceTest` | 8 + 2 + 10 passing; `JdbcCoverageLedgerRepositoryPostgresTest` Docker-gated abort (expected) |
| 4.3 | `DatasetManifestServiceTest` (+2), `KafkaDatasetManifestEventPublisherTest`, `DatasetManifestEventFactoryTest`, `BackfillWorkerTest` (+4) | All passing: 5, 2, 3, 12 respectively |
| 4.3-followup | `DatasetManifestServiceTest` (+6 new: evaluated-empty, evaluated-with-gaps rename, unavailable-null-service, unavailable-lookup-throws rename, `publishReliably` not-configured/success/failure/already-published), `DatasetManifestEventFactoryTest` (+1 deterministic-eventId), `BackfillWorkerTest` (4 auto-publish tests rewritten to verify `publishReliably` delegation), `JdbcDatasetManifestPublicationRepositoryPostgresTest` (new, 6 tests, Docker-gated), `DatasetManifestPublicationRecoverySchedulerTest` (new, 3 tests) | All passing (10, 4, 12, 0-ran/Docker-gated-abort, 3 respectively) |

## Phase 4.3 Reliability & Correctness Completion (follow-up)

A dedicated follow-up pass after the initial Batch 4.3 implementation, closing two specific gaps without touching anything else in Phase 4.1/4.2/4.3's original scope:

- **Fix A (missing-data correctness):** added `MissingDataEvaluationStatus { EVALUATED, UNAVAILABLE }` and a new `DatasetManifest.missingDataEvaluationStatus` field (schemaVersion bumped 1 → 2, a genuine shape change — never bumped for retries). `DatasetManifestService.missingDataSummary()` now returns this status alongside the gap list, so an unavailable/failed coverage lookup is never indistinguishable from "coverage checked, zero gaps found."
- **Fix B (publication reliability):** added an additive `dataset_manifest_publications` outbox table (migration `V18`), `DatasetManifestPublicationRepository`/`JdbcDatasetManifestPublicationRepository`, and `DatasetManifestService.publishReliably(UUID jobId)` — now the single shared entry point for both `BackfillWorker`'s automatic completion hook and `HistoricalController`'s manual publish endpoint. Publication intent is persisted (`PENDING`) before the Kafka send; the async result marks the row `PUBLISHED` or `FAILED`. A new `DatasetManifestPublicationRecoveryScheduler` retries `PENDING`/`FAILED` rows after a restart or Kafka outage, up to a configurable max-attempts. Logical publication identity is `(job_id, dataset_version, completeness_status)`, deliberately not `job_id` alone (see rationale in the implementation report). `DatasetManifestEventFactory`'s `eventId` is now deterministic (`UUID.nameUUIDFromBytes`) instead of random, giving Kafka consumers a stable dedup key across retries.

Full rationale, failure/recovery behavior, and idempotency limitations are in `PHASE_4_IMPLEMENTATION_REPORT.md`.

## Full regression history

| Point in time | Main project result | Flink-datalake result |
|---|---|---|
| Phase 3 baseline | 468/468 passed, 1 pre-existing skip | 17/17 passed |
| After Batch 4.1 | increased (exact count folded into Batch 4.2 baseline below) | unaffected (no files in this module changed) |
| After Batch 4.2 | 491/491 passed, 1 pre-existing skip | unaffected |
| After Batch 4.3 | 497/497 passed, 1 pre-existing skip | unaffected (no files in this module changed) |
| After Phase 4.3 reliability follow-up | **506/506 passed, 1 pre-existing skip** (plus the new `JdbcDatasetManifestPublicationRepositoryPostgresTest` class, like the pre-existing `JdbcCoverageLedgerRepositoryPostgresTest`, aborts at `@BeforeAll` with 0 tests run when Docker is unavailable — not counted as a failure) | unaffected (no files in this module changed) |

Zero regressions observed across all three implemented batches and the reliability follow-up. `flink-datalake` module was not re-run after 4.1-4.3 or the follow-up because no file under that module was touched — this is a scope statement, not a verified re-run, and should be re-confirmed before a production release if full certainty is required.
