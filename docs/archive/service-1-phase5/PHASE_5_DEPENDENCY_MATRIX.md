# Phase 5 — Dependency Matrix

Classifies every Phase 5 batch's work into: **independent** (can proceed now), **runtime-validation-dependent** (code/design can proceed, but final acceptance needs Docker/live infra), and **blocked-until-Phase-4-closure** (should not even start design/implementation until a specific Phase 4 item is resolved, because its own design depends on that outcome).

## 1. Phase 4 items this phase depends on

| Phase 4 item | Status (per `docs/service-1-phase4/PHASE_4_RUNTIME_VALIDATION_PENDING.md`) | Phase 5 batches depending on it | Dependency type |
|---|---|---|---|
| Batch 4.3 reliability follow-up — Postgres/Kafka outbox runtime verification | Code-complete, unit/mock-tested; real Postgres/Kafka-outage/restart scenarios unverified (Docker unavailable) | 5.4 (reuses the outbox pattern for `ResearchDataset` publication) | Runtime-validation-dependent — Batch 5.4 can be *designed and implemented* against the existing pattern now; its own new outbox instance inherits the same unverified-at-runtime status until Phase 4.3's verification (and its own) completes. |
| Batch 4.4 — Iceberg compaction operationalization | Code-complete; real compaction-under-load and scheduling-mechanism confirmation pending (Docker unavailable) | 5.2, 5.3, 5.5 (all add to or depend on the same Flink/Iceberg stack staying healthy at scale) | Runtime-validation-dependent, with elevated risk (R8) — these batches can be implemented and tested against embedded/local Iceberg (as existing tests already do), but cannot be considered operationally complete until 4.4 closes. |
| Batch 4.5 — TimescaleDB compression/retention operational verification | Code-complete (migration V15 exists); live verification pending (Docker unavailable) | Indirectly 5.2/5.5 (new timeframe data adds to the same TimescaleDB storage growth concern) | Runtime-validation-dependent, lower urgency — Phase 5 does not change the compression policy itself, only adds more rows to compress. |

**No Phase 5 batch is "blocked-until-Phase-4-closure"** in the strict sense of being unable to even begin design — every dependency above is of the "implementable now, operationally unconfirmed until Docker is available" variety, consistent with how Phase 4 itself proceeded. This must not be read as license to silently skip verification later; it is a sequencing classification, not a waiver.

## 2. Phase 5 internal batch dependencies

| Batch | Depends on | Reason |
|---|---|---|
| 5.1 | (none) | Foundational orchestration layer. |
| 5.2 | 5.1 | New Flink jobs' executions are tracked as `DatasetProcessingJob`s. |
| 5.3 | 5.2 (for new tables), existing Phase 4.4 compaction wiring | Extends existing compaction job; needs new tables to exist to decide/test partition strategy. |
| 5.4 | 5.1, 5.2 | Needs processing-job tracking and actual multi-timeframe data to assemble a meaningful dataset. |
| 5.5 | 5.1, 5.2 (shared derivation mechanism) | Delivers the actual timeframe data and correction-reprocessing loop. |
| 5.6 | 5.4 (and benefits from 5.2/5.3 being reasonably complete for query performance) | Needs a dataset model and reasonably compacted tables to query against. |
| 5.7 | 5.1, 5.4 (and is cross-cutting across all others) | Lineage/observability formalizes what every other batch's entities already produce. |

## 3. Classification summary

| Classification | Batches |
|---|---|
| Independent (no external runtime dependency to begin) | 5.1 |
| Runtime-validation-dependent (implementable now, Docker needed for full sign-off) | 5.2, 5.3, 5.4, 5.5, 5.6, 5.7 |
| Blocked-until-Phase-4-closure (cannot even begin) | none |

## 4. What should wait for explicit decisions (cross-reference to `PHASE_5_DECISIONS_REQUIRED.md`)

Independent of Docker/runtime availability, these items should not proceed without an explicit decision first, because implementation choices would otherwise be made unilaterally on ambiguous requirements:

- D1 (Iceberg read-path mechanism) — before starting Batch 5.6 code.
- D2 (table strategy for new timeframes) — before starting Batch 5.3's new-table work.
- D3 (bulk-export mechanism) — before finalizing Batch 5.6's full endpoint surface (the core discovery/metadata endpoints can proceed without this decision).
- D4 (cross-service auth) — before exposing any new endpoint to S2/S3 in a non-local environment.
- D8 (Flink job scheduling mechanism) — before Batch 5.2/5.3 can be considered operationally deployable, independent of Docker availability for testing.
