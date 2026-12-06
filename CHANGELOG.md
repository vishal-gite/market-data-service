# Changelog

This changelog begins at the point this documentation restructuring was
performed. Prior history is preserved in `docs/archive/` as historical phase
reports rather than retroactively reconstructed here.

## [Unreleased]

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
  consolidating ~95 previously fragmented phase-specific markdown files.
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
