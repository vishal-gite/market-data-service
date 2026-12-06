# D1–D9 Decision Register (Resolved)

Supersedes `PHASE_5_DECISIONS_REQUIRED.md` dispositions where corrected. Original decision text is preserved for traceability; each is marked **DECIDED** (technical, within engineering authority, backed by evidence), **PROPOSED** (clear recommendation, but depends on unverified runtime behavior or minor operational tuning), or **REQUIRES OWNER APPROVAL** (business/product/cost tradeoff that engineering cannot unilaterally resolve).

## D1 — Iceberg read mechanism: direct app read vs. separate Flink job

- **Options**: (a) Spring app reads Iceberg directly via the Java API for bounded queries; (b) a separate always-running Flink job serves reads; (c) introduce a query engine (Trino) over Iceberg.
- **Evidence**: Spring app already has network/credential access to the same Postgres instance backing the Iceberg JDBC catalog (confirmed — same instance, no new credential surface). No read path exists today in any form.
- **Trade-off**: (a) is simplest, lowest-latency for bounded queries, no new always-on process; (b) adds an unnecessary long-running service for what is fundamentally a request/response pattern; (c) is unjustified new infrastructure per the technology-evaluation constraint.
- **Recommendation**: (a) — direct bounded Iceberg read from the Spring app for metadata/bounded-query categories; async Flink/batch job only for large exports (not for interactive reads).
- **Status: DECIDED.**
- **Impact**: new Iceberg-read code path in the main Spring app (new dependency on Iceberg Java API client libraries in the app's classpath — a build-file change, not a runtime infra change).

## D2 — Per-timeframe Iceberg tables vs. single table with partition evolution

- **Resolved in `TARGET_ARCHITECTURE_FINAL.md` §5**: single table, add instrument-token partition field via partition evolution.
- **Status: DECIDED.**

## D3 — Bulk export mechanism for S2/S3

- **Options**: (a) async Parquet export to Garage with presigned URL; (b) direct Iceberg catalog access granted to S2/S3; (c) synchronous large REST payloads.
- **Evidence**: (b) would require exposing catalog credentials (explicitly prohibited by the mandate); (c) would violate the large-result-handling principle and risk unbounded memory/response size.
- **Recommendation**: (a).
- **Status: DECIDED** for the *mechanism*. **REQUIRES OWNER APPROVAL** for the *parameters*: export file retention window in Garage, export format variants needed (single Parquet vs. partitioned export set), and whether exports should be deduplicated/cached across repeated requests for the same revision (cost vs. simplicity trade-off) — these are cost/product decisions, not resolved here.

## D4 — Cross-service auth: does it already exist?

- **Evidence**: confirmed it exists (`ServiceApiTokenFilter`, shared bearer token, `WebSecurityConfig`) — previously marked UNVERIFIED, now verified.
- **Recommendation**: reuse as-is for Phase 5; do not introduce per-service scoping in this phase (G13, accepted limitation).
- **Status: DECIDED** (reuse existing mechanism unchanged). Whether to later introduce per-service scoped tokens is **REQUIRES OWNER APPROVAL** if/when S2 or S3 need differentiated access — explicitly out of this phase's scope, not silently resolved.

## D5 — Early-closure trading-session modeling

- **Evidence**: confirmed absent anywhere in the calendar module or aggregator.
- **Recommendation**: do **not** build this in Phase 5 — it is a calendar-module gap that predates and is independent of Phase 5's objective, and fixing it would be unrelated refactoring of completed work (prohibited by the mandate).
- **Status: REQUIRES OWNER APPROVAL** if the business wants it addressed at all — this is a genuine, standing data-quality gap (affects daily/hourly candle correctness on early-closure days) that should be tracked as its own backlog item outside Phase 5, not silently deferred forever without visibility.

## D6 — What metrics/observability backend does the platform already use?

- **Evidence**: Micrometer is used for publishing metrics (`MicrometerPublishingMetrics`, confirmed from earlier exploration in this engagement); a Slack alert channel exists (`SlackAlertNotificationChannel`). No dedicated APM/tracing backend (e.g. Prometheus/Grafana/Datadog) was confirmed as wired up in this pass — this specific question was not re-verified in this correction pass's two agent dispatches and remains as stated previously.
- **Recommendation**: reuse Micrometer for all new Phase 5 metrics (processing throughput/latency, job failure counts, stale-partition backlog size) — consistent with existing instrumentation, no new library.
- **Status: PROPOSED** for metrics continuity; **UNVERIFIED** whether a dashboard/alerting backend actually consumes these metrics today — flagged for direct confirmation before Phase 5.7 observability work begins (not blocking 5.1-5.6).

## D7 — (Not present in original register as a separate numbered item in the retained source; if D7 refers to "dataset schema evolution policy," see below.)

- **Clarification**: the original Decisions Required document's D7 concerned schema evolution policy for datasets. **Resolution**: `datasetSchemaVersion` increments are additive-preferred (new nullable columns) within a `research_datasets` scope; breaking changes require a **new** `research_datasets` row (new `dataset_key`), not an in-place breaking change to an existing scope's schema — consistent with the immutability principle in `DATASET_VERSIONING_AND_LINEAGE.md`.
- **Status: DECIDED.**

## D8 — How should Flink jobs be scheduled in production?

- **Resolved in `FLINK_EXECUTION_AND_RECOVERY.md` §2**: new bounded job submitted to the existing session cluster via the existing `flink run` pattern, triggered by the existing Spring `@Scheduled` mechanism.
- **Status: PROPOSED** (coherent and low-risk, but cluster capacity and REST-submission reliability are unverified without Docker/Flink runtime access — see that document §4).

## D9 — (If D9 in the original register concerned dataset retention/deletion policy)

- **Clarification**: cost/retention policy for `research_dataset_revisions` history and Iceberg snapshot expiry windows.
- **Resolution proposed**: revisions metadata retained indefinitely (cheap); Iceberg snapshot expiry window (how many days of snapshot history `ExpireSnapshots` retains) is a storage-cost vs. time-travel-query trade-off.
- **Status: REQUIRES OWNER APPROVAL** for the exact snapshot-retention window (e.g. 7 days vs. 30 days) — engineering can implement either; the choice depends on whether time-travel debugging/audit needs are a business priority.

## Summary table

| ID | Topic | Final status |
|---|---|---|
| D1 | Iceberg read mechanism | DECIDED |
| D2 | Table/partition strategy | DECIDED |
| D3 | Export mechanism | DECIDED (mechanism) / REQUIRES OWNER APPROVAL (parameters) |
| D4 | Cross-service auth | DECIDED (reuse) / REQUIRES OWNER APPROVAL (future scoping) |
| D5 | Early-closure modeling | REQUIRES OWNER APPROVAL (whether to fund at all; not in Phase 5 regardless) |
| D6 | Observability backend | PROPOSED (metrics library) / UNVERIFIED (dashboard existence) |
| D7 | Schema evolution policy | DECIDED |
| D8 | Flink job scheduling | PROPOSED (needs runtime validation) |
| D9 | Retention/snapshot expiry window | REQUIRES OWNER APPROVAL |

No business-sensitive decision (D3 parameters, D4 future scoping, D5, D9) has been silently converted to an approved technical decision — each retains an explicit owner-approval flag above.
