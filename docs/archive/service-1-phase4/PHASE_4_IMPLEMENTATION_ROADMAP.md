# Phase 4 — Implementation Roadmap

**Status: PROPOSAL ONLY — awaiting explicit approval before any batch begins.** No batch described here has been started. Each batch is scoped to be independently implementable, testable, and reversible, consistent with master-prompt rule "Do not combine unrelated changes into one large implementation batch."

---

## Batch 4.1 — Instrument Master Point-in-Time Snapshot Archival

- **Objective:** Close the instrument-master archival gap identified in Current State Analysis §3 — capture a durable, point-in-time, per-provider snapshot of the instrument universe going forward.
- **Existing classes to modify:** `ProviderInstrumentMappingSyncScheduler` (add a snapshot-write call alongside existing sync logic), Kite/Dhan/Angel sync services (expose the raw/structured master records they already parse, for the snapshot writer to consume).
- **New classes:** `ProviderInstrumentMasterSnapshotRepository` (or similar), snapshot DTO.
- **Database migrations:** New additive table `provider_instrument_master_snapshots` (see Data Model §1.1). No changes to existing tables.
- **Kafka contract changes:** None.
- **Backward compatibility:** Fully additive; no existing behavior changes.
- **Unit tests:** Snapshot writer persists expected rows for a representative sync response per provider; duplicate `(provider, snapshot_date, provider_instrument_id)` is handled (upsert or skip, decide during implementation).
- **Integration tests:** Scheduler run end-to-end against the existing sync test fixtures, asserting snapshot rows are created without altering existing mapping-table behavior.
- **Runtime validation:** Requires a real or mocked provider master response; Docker/DB dependent for full integration test, same pattern as existing sync tests.
- **Acceptance criteria:** A full day's snapshot exists after sync runs for each enabled provider (Dhan/Angel still gated by `liveFeedEnabled()` exactly as today — no change to activation policy). Existing mapping-registration tests continue passing unmodified.
- **Dependencies:** None (first batch).
- **Decision needed first:** raw-payload (`jsonb`) vs. structured-only storage (see Decisions Required).

## Batch 4.2 — Coverage Ledger Job-Completion Wiring + Timeframe Generalization

- **Objective:** Make `historical_coverage_ledger` reflect backfill job completions synchronously, and cover all timeframes, not just 1m.
- **Existing classes to modify:** `BackfillWorker` (add a ledger-update call on job/chunk completion), `HistoricalCoverageGapDetectionService`/`Scheduler` (generalize timeframe filter).
- **New classes:** None required if the existing ledger schema already supports multiple timeframes per row (confirm during implementation — do not assume).
- **Database migrations:** Optional additive `source` column (see Data Model §1.2) to distinguish ledger rows written by job-completion vs. scheduled reconciliation.
- **Kafka contract changes:** None.
- **Backward compatibility:** Existing weekly reconciliation scheduler is **retained unchanged** as a safety net for live-ingestion coverage that never went through a backfill job; this batch adds a second writer, it does not replace the first.
- **Unit tests:** `BackfillWorker` completion triggers correct ledger upsert for COMPLETE/PARTIAL/FAILED job outcomes.
- **Integration tests:** End-to-end backfill job → ledger row assertion, across at least two timeframes (1m + one other).
- **Runtime validation:** Existing backfill integration test harness, extended.
- **Acceptance criteria:** Ledger reflects job outcomes immediately upon completion; weekly scheduler continues to run and does not duplicate/conflict with job-completion-written rows (idempotent upsert on existing PK).
- **Dependencies:** None (can run parallel to 4.1).

## Batch 4.3 — Dataset Manifest Schema Extension + Auto-Publish Hook

- **Objective:** Close the manifest gaps in Current State Analysis §5 / Data Model §1.3: add missing target-contract fields additively, make manifest version increment, add an automatic publish-on-completion hook.
- **Existing classes to modify:** `DatasetManifest` (add nullable fields), `DatasetManifestService` (version increment logic, populate new fields from existing data), `BackfillWorker` (add auto-publish call on completion, reusing the existing `KafkaDatasetManifestEventPublisher`/`HistoricalController` publish logic rather than duplicating it).
- **New classes:** None expected — this is additive field population, not new infrastructure.
- **Database migrations:** None required if manifest fields are computed/assembled at publish time rather than persisted separately (confirm against current manifest persistence approach during implementation; if manifests are persisted, additive nullable columns only).
- **Kafka contract changes:** `DatasetManifestEvent` payload grows with new optional fields — backward compatible for any consumer ignoring unknown fields (standard JSON forward-compatibility; confirm S2/S3 consumers use lenient deserialization, which is a cross-team coordination item, not purely an S1 change).
- **Backward compatibility:** Manual publish endpoint remains available and unchanged; auto-publish is additive behavior on top.
- **Unit tests:** New field population logic (sourceLineage from chunk executions, assetClass derivation, etc.) tested per field.
- **Integration tests:** Job completion triggers automatic manifest publish + Kafka event, verified via existing Kafka test harness pattern used for other publishers.
- **Runtime validation:** Confirm no duplicate publish occurs if a job is manually republished after auto-publish already fired (idempotency check needed).
- **Acceptance criteria:** All currently-identified target-contract fields that are derivable from existing data are populated; version increments on republish; auto-publish fires exactly once per job completion; existing manual endpoint still works.
- **Dependencies:** Benefits from 4.2 (ledger `missingDataSummary` enrichment) but is not strictly blocked by it — can proceed with chunk-execution-derived data alone if 4.2 is delayed.

## Batch 4.4 — Iceberg Compaction Operationalization

- **Objective:** Confirm/establish that `IcebergCompactionJob` actually runs in a live environment — currently code-complete but with no confirmed scheduler/cron.
- **Existing classes to modify:** None (job logic itself is not in question); add deployment/scheduling configuration only (e.g., a Compose/k8s CronJob entry, or a trigger from `DataLakeArchiveJob`'s own checkpoint count if a push-based trigger is preferred — decide during implementation).
- **New classes:** Possibly a thin scheduling wrapper, if no existing scheduler mechanism applies to Flink standalone job submission.
- **Database migrations:** None.
- **Kafka contract changes:** None.
- **Backward compatibility:** N/A — this closes an operational gap, not a code gap.
- **Unit tests:** N/A (operational, not logic change) — existing `IcebergCompactionJob` unit tests presumably already cover the rewrite logic; confirm, do not duplicate.
- **Integration tests:** Requires a live Flink + Iceberg + Garage stack (Docker-dependent); document as pending operational verification if the sandbox cannot run it, consistent with how V15's Timescale compression policy was handled in this phase.
- **Runtime validation:** Must be validated in an environment where Docker/Flink/Garage are reachable — explicitly out of reach in this analysis sandbox.
- **Acceptance criteria:** Small-file count stabilizes under the configured 512 MiB target / 60-minute rate limit under a realistic sustained ingestion load (requires the storage/Kafka throughput estimates in the Risk Register to be revisited with real measurements once operational).
- **Dependencies:** None technically, but low priority relative to 4.1-4.3 since it does not block correctness, only storage efficiency.

## Batch 4.5 — TimescaleDB Compression/Retention Policy Operational Verification

- **Objective:** Confirm V15's `add_compression_policy` calls actually execute successfully against a live TimescaleDB instance (currently unverified due to no reachable Docker/Timescale instance in this sandbox).
- **Existing classes to modify:** None (migration is already written); this is a verification task.
- **New classes:** None.
- **Database migrations:** None new — verify V15 as-is.
- **Backward compatibility:** N/A.
- **Unit/Integration tests:** Run the existing (if any) R11 integration test referenced in the Phase 3 summary ("Docker-dependent execution remains pending") in a real environment.
- **Runtime validation:** Requires Docker + TimescaleDB extension availability.
- **Acceptance criteria:** Compression policies confirmed active via `timescaledb_information.compression_settings`/`jobs` views; no errors in policy execution.
- **Dependencies:** None; can run independently, ideally before Batch 4.1-4.3 go to production (capacity planning assumption check).

## Batch 4.6 (DEFERRED — requires explicit separate approval) — Live-Forward Microstructure Capture

- **Objective:** Add live WebSocket depth/order-book capture and archival, per Target Architecture §5.
- **Explicitly NOT started without separate, explicit user approval**, per master-prompt §6/§9. Listed here only for roadmap completeness and sequencing (would follow 4.1-4.5, since it depends on no existing component but is the highest-risk/highest-new-infrastructure item).
- Prerequisites before approval can even be meaningfully requested: confirm production WebSocket subscription impact with the broker providers (additional depth subscription may count against connection/channel limits — UNVERIFIED, needs provider-specific confirmation), confirm storage budget, confirm retention policy requirements from likely S2/S3 consumers.

---

## Recommended sequence

1. **4.5** (Timescale verification) — low-risk, de-risks capacity assumptions early.
2. **4.1** (instrument master snapshot archival) — foundational, no dependencies.
3. **4.2** (coverage ledger wiring) — foundational, parallel to 4.1.
4. **4.3** (manifest extension) — builds on 4.2's enrichment, start after 4.2 lands.
5. **4.4** (compaction operationalization) — lower priority, can run anytime after 4.5 confirms the storage layer is healthy.
6. **4.6** (live depth) — **on hold, pending explicit separate approval**, not sequenced into the default roadmap.

Each batch above should be implemented and tested independently with full regression (existing test suite must continue passing: 468/468 main, 17/17 flink-datalake, as the Phase 3 baseline) before merging the next.
