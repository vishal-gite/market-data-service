# Changelog

This changelog begins at the point this documentation restructuring was
performed. Prior history is preserved in `docs/archive/` as historical phase
reports rather than retroactively reconstructed here.

## [Unreleased]

### Service 1 Batch 1 of 8 — Canonical Instrument Identity, Provider Provenance and Historical Mapping Correctness
- R1.03 (complete point-in-time canonical mapping validation): added
  `CanonicalInstrumentMappingService.resolveMappingCoverage(provider,
  providerInstrumentId, from, to)`, which performs an actual interval-coverage
  walk across all valid (non-revoked) mapping-version windows clipped to
  `[from, to)` — distinguishing continuous single-identity coverage from a
  mid-range unmapped gap bounded by the same canonical id (A → unmapped → A),
  a genuine A → B → A identity transition, leading/trailing gaps, and
  overlapping conflicting mappings. `DatasetManifestService
  .resolveManifestCanonicalInstrumentId()` now uses this instead of the
  weaker distinct-canonical-ids-only check, so an incomplete/ambiguous
  mapping leaves the manifest's `canonicalInstrumentId` unresolved rather
  than being misclassified as fully resolved.
- R1.04 (enforce persisted historical provider identity on retry/resume):
  `BackfillTaskCoordinator.resumeJob()` now verifies the job's persisted
  provider (`job.provider()`, `V31`) against the currently active
  `HistoricalMarketDataProvider` bean before resuming, refusing to proceed
  (recording `PARTIALLY_FAILED` with an explicit message) on a mismatch
  rather than silently continuing with a different provider's data. Pre-V31
  job records without a persisted provider are resumed as before.
- B1.03 (cross-provider / historical identity isolation): confirmed existing
  protections — `CandleIdentityConflictRepository`-backed durable rejection
  recording (not merely WARN-logged) on both the live (`JdbcCandleRepository`)
  and historical (`JdbcHistoricalBackfillRepository`) upsert paths, and
  `CanonicalInstrumentAttributes.identityKey()`'s inclusion of exchange,
  segment, option type, strike, expiry, underlying, and trading symbol —
  already correctly isolate CE/PE, cross-underlying, cross-exchange/segment,
  and expired-contract-token-reuse scenarios from colliding into the same
  canonical identity. Added `CanonicalInstrumentIdGeneratorTest` as
  regression evidence; no production code changes were required.
- B1.04 (historical dataset identity consistency and consumer readiness):
  verified `DatasetManifestEventFactory.isReadyForConsumption()` already
  gates `DATASET_READY` on `canonicalInstrumentId == null`; the R1.03 fix to
  the underlying resolver is therefore sufficient to prevent datasets with
  gapped/ambiguous historical mapping coverage from being marked ready.

### Service 1 Batch 2 of 8 — Durable Market Data Archival, Transactional Outbox, Idempotency and Correction Ordering (migration V38)
- R1.10 (atomic candle persistence and durable archival intent): replaced the
  disk-spool-based archival path (`HistoricalArchiveSpooler`/
  `HistoricalArchiveSpoolReplayEngine`) with a DB-backed transactional outbox
  (`historical_archive_outbox`, `V38`), generalizing the already-proven
  `candle_correction_outbox` (`V25`) pattern. `JdbcCandleRepository
  .upsertWithArchiveIntent()` and `JdbcHistoricalBackfillRepository
  .batchUpsertHistoricalCandlesWithArchiveIntent()` are new `@Transactional`
  methods that insert the outbox row in the SAME database transaction as the
  candle's own persistence (live-normal-close and historical-backfill paths
  respectively); a failure durably recording archival intent now rolls back
  the candle write too, rather than silently losing it from the archival
  pipeline. `MarketDataPublishingServiceImpl.onCandleClosedEvent()` and
  `BackfillWorker`'s chunk-retry loop were rewired to call these atomic
  methods instead of persisting then separately publishing.
- R1.11 (stable logical archival identity): added
  `HistoricalArchiveRecord.computeLogicalEventId(...)`, a deterministic id
  derived from canonical instrument, provider, timeframe, bucket, source
  system and revision (never a random UUID); `historical_archive_outbox` is
  unique on this id, so a retried/replayed publish is idempotent (the same
  logical observation) while a genuinely new correction (distinct revision)
  still receives its own distinct identity.
- R1.12 (remove archival acknowledgement write amplification): the new
  outbox uses indexed single-row `UPDATE`s for claim/ack instead of the old
  spool's read-entire-file/rewrite-remainder pattern; acknowledging one
  record never touches or rewrites the rest of the backlog (verified against
  a synthetic 500-row backlog).
- R1.13 (concurrency-safe archival recovery and publication claims):
  `JdbcHistoricalArchiveOutboxRepository.claimBatch()` uses
  `FOR UPDATE SKIP LOCKED` with a stale-claim lease reclaim (abandoned
  `DISPATCHING` rows past the lease window become reclaimable), preventing
  double-claims across concurrent workers while still letting a crashed
  worker's claim recover. The same stale-claim-reclaim fix was also applied
  to the pre-existing `JdbcCandleCorrectionOutboxRepository`.
- R1.14 (accurate archival publication reconciliation):
  `HistoricalArchiveOutboxRepository.countsForJob()` reconciles distinct
  logical archival identities (`attempted`) against distinct confirmed
  acknowledgements (`confirmed`), so duplicate acknowledgements of the same
  observation never inflate the completed count and a retried-but-still-
  pending observation never inflates the expected count.
  `HistoricalArchivePublicationTracker` prefers these outbox-derived counts,
  falling back to the legacy counter columns only when no outbox rows exist
  for a job (pre-migration jobs).
- R1.15 (authoritative candle selection and correction ordering):
  `JdbcCandleRepository.upsertBatch()`'s live-candle upsert guard now also
  requires `correction_sequence = 0` in both WHERE branches, preventing a
  stale/replayed original (pre-correction) live candle from silently
  overwriting an already-corrected authoritative row. The rejection path now
  distinguishes this stale-replay-after-correction case (new
  `CandleMetricsRecorder.recordStaleReplayAfterCorrection()` metric) from a
  genuine cross-provider identity conflict, so the two are never conflated
  in logs, metrics, or the `candle_identity_conflicts` audit table.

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
