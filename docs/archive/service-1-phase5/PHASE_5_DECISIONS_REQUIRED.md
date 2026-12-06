# Phase 5 — Decisions Required

These decisions must be made (by the user/product owner, not assumed by the implementer) before, or at the latest during, Phase 5 implementation. Each lists the question, the options identified by this analysis, and the recommendation where one is offered — recommendations are not approvals.

## D1 — Iceberg read-path mechanism for the query API (Batch 5.6)

**Question:** Should the main Spring Boot app read Iceberg directly (Option A), or should a separate Flink batch job materialize query-serving output (Option B)?

**Options:** see `PHASE_5_TARGET_ARCHITECTURE.md` §4.

**Recommendation:** Option A for metadata/bounded-query endpoints; Option B reserved for bulk timeframe derivation (Batch 5.2/5.5). Requires explicit approval because it introduces a new Iceberg library dependency into the main app for the first time.

## D2 — Table strategy for new timeframes (Batch 5.3)

**Question:** Should 3m/10m/30m/1h/1d candles live in sibling Iceberg tables (`historical.candles_5m`, etc.) or in the existing `historical.candles` table with `candle_interval` added to the partition spec?

**Options:** per-timeframe tables (simpler per-table compaction/retention tuning, more catalog objects) vs. single table with interval in partition spec (fewer tables, partition-pruning must be verified efficient for interval-scoped queries).

**Recommendation:** none offered — depends on expected query patterns from Batch 5.6, which are not yet concretely known. Must be decided with input from how S2/S3 actually intend to query (single-timeframe scans vs. cross-timeframe joins).

## D3 — Large-result/bulk-export mechanism (Batch 5.6 §4)

**Question:** Should S2/S3 read bulk historical data via direct Iceberg catalog access (their own tooling), or via a Service-1-hosted async export job producing a retrievable artifact?

**Options:** per `PHASE_5_API_DESIGN.md` §4.

**Recommendation:** none offered — this is a cross-service integration decision outside Service 1's unilateral control; requires agreement with S2/S3's own architecture and tooling choices.

## D4 — Cross-service authentication for the new query API

**Question:** Does an existing service-to-service auth mechanism already exist in the platform for S2/S3 to call S1, or must one be introduced as part of Batch 5.6?

**Status:** **UNVERIFIED** by this analysis — not established either way from the code inspected. Must be confirmed before Batch 5.6 begins; do not default to no-auth.

## D5 — Early-closure trading-session modeling

**Question:** Should Phase 5 introduce explicit early-closure session modeling (none exists today, per `PHASE_5_CURRENT_STATE_ANALYSIS.md` §5), given it affects expected-candle-count correctness for coverage on such dates at every timeframe, not just the new ones Phase 5 adds?

**Options:** (a) add early-closure modeling now, scoped narrowly as a prerequisite fix; (b) explicitly document the limitation and exclude/flag affected historical dates from strict completeness checks until addressed separately.

**Recommendation:** option (b) for Phase 5 itself (narrow scope protection, per the master mandate's emphasis on not performing unrelated refactoring), with a clear, tracked follow-up item — but this is a correctness-affecting decision that should be made explicitly, not silently deferred.

## D6 — Metrics/observability backend (Batch 5.7)

**Question:** What metrics backend does the platform already use (if any) that new Phase 5 dashboards/alerts should target — e.g., is there an existing Prometheus/Grafana setup, or is `MetricConstants`/Micrometer currently unexported anywhere observable?

**Status:** not established by this analysis pass (out of the explored scope); must be confirmed before designing new dashboards to avoid building parallel, redundant tooling.

## D7 — Contract-selection-rule scope for v1 of `ResearchDataset` (Batch 5.4)

**Question:** What is the minimum viable set of `contractSelectionRule` types needed for the first research datasets (e.g., just "explicit instrument list" and "all weekly expiries in a date range"), versus a more general rule DSL?

**Recommendation:** start with the two simplest, most concretely useful rule types (explicit list; all-expiries-in-range) and extend only when a real consumer need is identified — avoids speculative generality.

## D8 — Flink job scheduling mechanism (Batch 5.2/5.3, R2 in the risk register)

**Question:** How should the new timeframe-derivation job and the existing (currently unscheduled) `IcebergCompactionJob` actually be triggered in a real deployment — Kubernetes CronJob, an internal Spring scheduler calling `flink run`, or another mechanism?

**Status:** not decided; Compose today only wires one-shot manual submission for the archive job and provides no scheduling for compaction. This is a genuine operational gap this phase should not leave unresolved by default.

## D9 — Whether Phase 5 implementation may begin before Phase 4.4/4.5 runtime validation completes

**Question:** Given several Phase 5 batches have components that are implementable/testable without Docker but not operationally verifiable without it (see `PHASE_5_DEPENDENCY_MATRIX.md`), should implementation proceed incrementally now (accepting re-work risk per R8), or wait for Phase 4.4/4.5 closure?

**Recommendation:** proceed with the Docker-independent portions (5.1 orchestration scaffolding, data-model/schema work, unit/integration-testable derivation logic) while explicitly flagging Docker-dependent acceptance criteria as pending — consistent with how Phase 4 itself was executed. Final sign-off on full completion still requires Phase 4.4/4.5 (and the new Phase 5 runtime items) to be validated.
