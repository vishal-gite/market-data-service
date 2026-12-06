# HANDOVER.md

A new engineer or AI agent should be able to continue work from this
document alone, without reading any prior conversation history.

## Current repository state
Documentation has just been comprehensively restructured (this pass) from
~95 fragmented phase-specific markdown files into the `docs/01-13` knowledge
base described by this file's sibling documents, plus root `README.md`/
`AGENTS.md`/`CLAUDE.md`/`.github/copilot-instructions.md`. **No production
code, tests, migrations, or runtime configuration were changed as part of
this restructuring** — see [`../../CHANGELOG.md`](../../CHANGELOG.md)
"Unreleased" section.

Prior to the documentation restructuring, the most recent substantive
engineering effort closed six remediation items (rem-4.1–4.6: transactional
correction outbox, provider-aware identity, authoritative candle selection,
Iceberg RowDelta hardening, stale-partition dedup, migration safety) and
Batches 5.2–5.7 of the historical dataset platform (bounded Flink derivation,
correction reconciliation + Iceberg maintenance, research dataset assembly,
bounded query API, async Parquet export, lineage/observability). Full detail:
`docs/archive/service-1-phase5/EXECUTION_TRACKER.md`.

## Current implemented capabilities
See [`../01-overview/IMPLEMENTATION_STATUS.md`](../01-overview/IMPLEMENTATION_STATUS.md)
for the authoritative, status-labeled list.

## Current verified capabilities
Same document — read the status column carefully. RUNTIME VERIFIED means
proven against live infrastructure; CODE-LEVEL VERIFIED means implemented
and tested but not yet proven live. Do not conflate the two.

## Remaining work
See [`../11-knowledge-base/PENDING_WORK.md`](../11-knowledge-base/PENDING_WORK.md).
Highlights: a populated-data live Flink derivation run, the Spring app's own
Flink/Garage code paths exercised live, live Kafka consumer-lag sampling,
and an end-to-end correction-reconciliation integration test.

## Known issues
See [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
(17 items, including an unauthenticated-when-misconfigured security gap,
missing 404 mappings, and a fragile Iceberg-snapshot-ID-ordering assumption).

## Important decisions
See [`../12-decisions/README.md`](../12-decisions/README.md) (9 ADRs).

## Latest relevant verification evidence
`docs/archive/service-1-phase5/SESSION_EVIDENCE_SUMMARY.md` and the evidence
ZIP referenced there document a real end-to-end `DatasetDerivationJob` run
against a live Flink cluster (reached `FINISHED`), a real Garage
presigned-URL verification via boto3, and a 667/667-passing full regression
run with real Docker infrastructure up.

## Recommended next engineering actions
1. Close the populated-data Flink derivation gap (see Pending Work).
2. Address KI-01 (auth fail-open-to-fail-closed) and KI-02 (404 mapping) —
   both are low-risk, high-value fixes.
3. Add the end-to-end correction-reconciliation integration test (KI-13).
4. Reconcile `p0-kafka-canonical-key` / `p2-flink-iceberg-parquet` against
   current source (tracked in Pending Work).
5. Keep this documentation set synchronized going forward — see
   [`DOCUMENTATION_MAINTENANCE.md`](DOCUMENTATION_MAINTENANCE.md).
