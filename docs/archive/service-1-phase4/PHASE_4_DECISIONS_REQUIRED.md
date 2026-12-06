# Phase 4 — Decisions Required

This document lists everything in the Phase 4 analysis that requires explicit user/business approval before implementation, external account/licensing action, or further technical verification outside this sandbox's reach. Per the master prompt, **no implementation proceeds until these are resolved.**

---

## 1. Decisions requiring explicit approval (architecture/scope)

| # | Decision | Context | Recommendation (not a decision) |
|---|---|---|---|
| D1 | Approve Batch 4.1 (instrument-master snapshot archival) scope: raw JSON payload storage vs. structured-subset-only storage | Data Model §1.1 | Structured-subset first (smaller, simpler); add raw JSONB later if a concrete reconciliation need arises |
| D2 | Approve Batch 4.2 (coverage ledger job-completion wiring + timeframe generalization) | Roadmap Batch 4.2 | Approve — low risk, additive, closes a real gap |
| D3 | Approve Batch 4.3 (dataset manifest field extension + auto-publish) | Roadmap Batch 4.3 | Approve — but confirm with S2/S3 teams that their Kafka consumers tolerate additive/unknown JSON fields before enabling auto-publish broadly |
| D4 | Approve Batch 4.4 (Iceberg compaction operationalization — scheduling mechanism) | Roadmap Batch 4.4 | Needs an infrastructure decision: Compose/k8s CronJob vs. push-trigger from the archive job — requires knowing the actual target deployment environment (not established in this repo) |
| D5 | Approve Batch 4.5 (Timescale compression/retention operational verification) | Roadmap Batch 4.5 | Approve — must run in an environment with Docker/Timescale reachable, which this analysis sandbox does not have |
| D6 | **Batch 4.6 — live-forward microstructure (depth/order-book) capture** | Target Architecture §5, Risk P4-R13 | **Explicitly requires separate, standalone approval** per master prompt. Do not bundle into general Phase 4 approval. Requires answering D7-D9 below first |
| D7 | If D6 is approved: which instruments/exchanges get live depth capture (all, or a limited pilot set)? | — | Recommend a small pilot (e.g., NIFTY/BANKNIFTY index + top-liquidity F&O) before full rollout, to validate storage/throughput assumptions with real measurements |
| D8 | If D6 is approved: what retention period for depth data? | — | No existing precedent in this repo; needs a business requirement from S2/S3 (e.g., for liquidity analytics) rather than a technical default |
| D9 | If D6 is approved: confirm with each broker (Kite/Dhan/Angel) whether adding depth-level WebSocket subscriptions impacts existing live tick connectivity/channel limits | — | **External/provider verification required** — cannot be resolved from documentation alone; likely requires direct provider support contact or sandbox testing |
| D10 | Bronze/raw-payload persistence layer | Target Architecture §4 | **Recommend NOT implementing in Phase 4** — no concrete incident/requirement justifies the cost today. Revisit only if a specific future need (e.g., a normalization bug requiring replay) arises |
| D11 | Lot-size effective-dated history (pre-existing R15) | Risk P4-R14 | Recommend scoping as a separate future phase/batch, not bundled into Phase 4 instrument-master archival work, since it is a distinct data model concern (contract terms vs. identity mapping) |

---

## 2. External account / API / licensing decisions

| # | Decision | Context | Notes |
|---|---|---|---|
| D12 | Angel One SmartAPI sandbox/production credentials needed to verify numeric limits (rate limits, request windows, full interval enum, OI endpoint parameters) | Provider Capability Matrix — most Angel One figures UNVERIFIED | Cannot be resolved without either live credentials or a readable browser session against `smartapi.angelone.in/docs` |
| D13 | Dhan documentation re-verification (`dhanhq.co/docs`, `docs.dhanhq.co`) from a normal browser session, to resolve the intraday-lookback-window conflict (current-day vs. 5-year) | Provider Capability Matrix §1c, Risk P4-R16 | The portal was inaccessible from this environment; needs manual verification or a live test API call |
| D14 | Legal/compliance review of Kite Connect, DhanHQ, and Angel One terms of use regarding historical data storage and redistribution | Provider Capability Matrix §8 | Not attempted in this session — explicitly flagged as requiring legal review, not a technical determination |
| D15 | Confirm whether Dhan's "Data Plan" subscription (required for historical/rolling-option endpoints per their SDK docs) is active/budgeted for this project | Provider Capability Matrix — DhanHQ notes | Commercial/billing decision, not technical |
| D16 | Confirm target deployment environment for the Flink/Iceberg/Garage archive pipeline (currently only Docker Compose configuration exists; no evidence of a live deployed environment) | Current State Analysis §6, Risk P4-R10 | Needed before Batch 4.4 can even be scoped concretely (what scheduler/cron mechanism is available depends on where this actually runs) |

---

## 3. Verifications needed before relying on specific numbers

| # | Item | Why it matters |
|---|---|---|
| D17 | Actual measured tick/candle payload sizes and real Parquet file sizes (current figures are estimates from `HISTORICAL_STORAGE_AND_VOLUME_VALIDATION.md` / `HISTORICAL_PERFORMANCE_AND_SCALE_MODEL.md`, not measurements) | Any capacity-planning decision (Kafka retention sizing, Iceberg compaction tuning, TimescaleDB disk sizing) is currently based on assumptions, not observed system behavior |
| D18 | Whether the 60-minute `IcebergCompactionJob` rate limit is adequate — this analysis provided only an illustrative estimate (NEW_ESTIMATE in Architecture/Storage audit), not a measurement, because real ticks/sec and file counts are unknown without an operational pipeline | Ties directly to D16/P4-R10 — cannot be properly tuned until the pipeline is confirmed running somewhere with real traffic |

---

## Summary — what I need from you before implementation begins

1. **Approve or modify Batches 4.1, 4.2, 4.3, 4.5** (low-risk, additive, no external dependencies) — these can start once approved.
2. **Decide D4** (compaction scheduling mechanism) — depends on knowing your actual target deployment environment.
3. **Explicitly approve or decline Batch 4.6** (live depth capture) as a separate decision — this is the only genuinely new, higher-risk capability in this package, and per the master prompt it must not be implemented without standalone approval.
4. **Decide D10/D11** (Bronze layer, lot-size history) — my recommendation is to decline/defer both for Phase 4; confirm or override.
5. **Arrange external verifications** (D12-D16) — these require resources outside this coding session (live credentials, legal review, deployment-environment knowledge) and block full confidence in several Provider Capability Matrix entries and the compaction/storage sizing in the Risk Register.

**No code, SQL, configuration, or Kafka schema has been modified in this session**, consistent with the Phase 4 master prompt's analysis-only constraint. All 7 requested deliverable documents are complete. Awaiting your decisions above before any implementation batch starts.
