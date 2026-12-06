# Phase 4 — Target Architecture

**Status: PROPOSAL ONLY. Not approved. No implementation has started.**

This document proposes the Phase 4 architecture evolution for Service 1, built strictly on top of the Phase 3 baseline described in `PHASE_4_CURRENT_STATE_ANALYSIS.md`. It respects all 18 non-negotiable architectural principles from the Phase 4 master prompt (modular monolith preserved, historical job engine preserved, canonical identity preserved, no new microservice, additive migrations only, no destructive backfills, Dhan/Angel left as operator policy decisions, no Rust/NSE-BSE production integration, Service 2/3 boundaries untouched).

---

## 1. Design principle: extend, don't replace

Every component below is an **extension** of an existing Phase 3 component unless explicitly marked `NEW`. Per master-prompt rule 4.2, each item below states its disposition.

| Component | Disposition | Reason |
|---|---|---|
| Historical backfill engine (`BackfillTaskCoordinator`/`BackfillWorker`) | **RETAIN** | Mature, no gaps found; reused unchanged for any new provider/timeframe/instrument-universe expansion |
| Canonical instrument mapping (`CanonicalInstrumentMappingServiceImpl`, V11) | **RETAIN** | Point-in-time resolution is correct; reused as the identity backbone for all Phase 4 work |
| Coverage ledger (V14 + `HistoricalCoverageGapDetectionScheduler`) | **OPTIMIZE** | Extend to be job-completion-triggered and timeframe-general (currently 1m-only, reconciliation-only) |
| Dataset manifest (`DatasetManifest`, V-whatever schema backs it) | **OPTIMIZE / REFACTOR** | Add missing target-contract fields additively; add automatic publish hook; keep existing MVP fields and Kafka contract backward-compatible |
| Instrument-master sync (`ProviderInstrumentMappingSyncScheduler`) | **INTRODUCE NEW COMPONENT (additive)** | A new point-in-time snapshot archival capability is needed alongside (not instead of) the existing daily re-sync; see §2 |
| Iceberg compaction (`IcebergCompactionJob`) | **OPTIMIZE (operationalize)** | Code exists; needs scheduling/wiring into a running environment — an operational, not architectural, gap |
| TimescaleDB compression/retention (V15) | **RETAIN pending verification** | Verify operationally against a live Timescale instance before relying on it in Phase 4 capacity planning |
| Live tick/depth capture pipeline | **INTRODUCE NEW COMPONENT** — **deferred, requires approval** | Genuinely new capability (Workstream 4); not a replacement of anything existing |
| Bronze/raw-payload persistence layer | **INTRODUCE NEW COMPONENT** — **deferred, requires approval** | Evaluated in §4; recommend NOT implementing yet (see rationale) |

---

## 2. Workstream 2 — Instrument Master Point-in-Time Archival (proposed)

**Problem:** Today, a provider token only enters the historical record if the sync process explicitly registers/updates a mapping for it (see Current State Analysis §3). There is no raw, point-in-time snapshot of "everything the provider's instrument master contained on date D," independent of whether the system ever requested/used those tokens.

**Proposed addition (additive, no schema change to existing tables):**
- A new table, e.g. `provider_instrument_master_snapshots`, storing the **full raw provider master response** (or a structured subset: token, symbol, exchange, segment, expiry, strike, lot size, as published) per provider per sync run, keyed by `(provider, snapshot_date)`, append-only.
- Populated by the *existing* sync schedulers (Kite 08:00 IST, Dhan 08:05 IST, Angel 08:10 IST) as an additional write alongside their current canonical-mapping registration logic — no new scheduler, no change to sync cadence or provider configuration behavior.
- This does **not** retroactively recover history that predates the snapshot program's start — per master-prompt constraint, this must be stated explicitly: it is a **forward-looking** capability only. It cannot reconstruct instrument masters from before Phase 4 deployment.
- Decision required from user: full raw payload storage (larger, higher fidelity) vs. structured-subset storage (smaller, easier to query) — see `PHASE_4_DECISIONS_REQUIRED.md`.

## 3. Workstream 3 — Coverage Ledger Extension (proposed)

- Extend `historical_coverage_ledger` (V14) to cover all supported timeframes, not just 1m (additive column or additional rows per timeframe — schema already has `timeframe` as part of its structure per the audit; verify exact column before implementing).
- Add a coverage-update call from `BackfillWorker`'s job-completion path (synchronous update of ledger rows for the completed job's instrument/timeframe/date range) **in addition to**, not instead of, the existing independent weekly reconciliation scheduler (which remains as a safety net for live-ingestion-only coverage that never went through a backfill job).
- No new tracking system — this is purely wiring an existing table to an existing completion event.

## 4. Workstream 5 — Bronze/Silver Evaluation: Recommendation

**Recommendation: do NOT implement Bronze/Silver/Gold layering in Phase 4.**

Rationale:
- No raw/unvalidated payload persistence exists today, and building one is a genuinely new, non-trivial capability (new Kafka topic, new storage tier, retention/compaction planning) — not a relabeling exercise.
- The stated benefit of a Bronze layer is **replay/re-normalization after a validation-logic bug fix**. This is a real but narrow benefit; it has not been requested as a concrete requirement, and no current incident or defect pattern in the repo's test/issue history was found to justify its cost (per master-prompt rule: do not introduce this merely for architectural fashion).
- The existing TimescaleDB(live, 90-day tick retention)/Iceberg(candle archive) split already provides genuine separation of live-operational vs. long-term storage concerns, which addresses most of Workstream 5's underlying operational question (where does data live over time) without a new layer.
- **If** replay-after-bug-fix becomes a concrete, approved requirement in the future, the addition would be: a new `rawProviderPayload` Kafka topic (short retention, e.g. 7 days, just enough to catch a bug and reprocess) + a lightweight Flink or Kafka Streams re-normalization job. This is deferred per master-prompt §6 and listed as a future option in the Risk Register and Decisions Required docs, not a Phase 4 commitment.

## 5. Workstream 4 — Live-Forward Microstructure Capture (evaluated, explicitly deferred pending approval)

Per master-prompt rule, historical depth/tick backfill is **not implemented** (confirmed unavailable from all three providers — see Provider Capability Matrix). If live-forward capture is approved in the future, the design would be:

- **New Kafka topic** `marketdata.depth.live` (or similar), separate from `historicalArchive` — depth/order-book snapshots are a structurally different payload (nested bid/ask arrays) from OHLCV candles and must not be forced into the existing candle schema.
- **Reuse `OrderBookDepth`** (`src/main/java/com/marketdata/common/models/OrderBookDepth.java`) as the base model — it currently supports 5 levels; extending to Angel One's 20-level mode requires either generalizing the array size or adding a "levels supplied" field, which is a model change, not a from-scratch build.
- **New Iceberg table** (not a reuse of `historical.candles`) with its own partition spec, since depth data has a materially different schema and write cadence.
- **New or generalized Flink job** — `DataLakeArchiveJob` is currently candle-specific (source topic, validation, and sink table are all candle-oriented); either a parallel job or a parameterized generalization is needed. Recommend a **parallel job** initially (lower risk, no regression surface on the existing candle pipeline), to be merged/generalized later only if duplication becomes a maintenance burden.
- **Storage estimate (illustrative only, see Data Model / Risk Register for the full calculation):** linear extrapolation from the existing 5-level tick estimate (≈200B raw/≈50B Parquet per tick) to 20 levels yields roughly 4x payload size — **this is a rough planning estimate, not a measurement**, and actual encoding/compression will differ.
- **This capability requires explicit user approval before any implementation**, per master-prompt §6/§9, including confirmation of: retention period, which instruments/exchanges, and WebSocket subscription changes with the live provider connections (impacts production connectivity, not just storage).

## 6. Data flow diagram (textual, current + proposed additive components marked)

```
[Kite/Dhan/Angel WebSocket] --live ticks--> [Normalization/Validation (in-memory)] 
      --> [Kafka: normalizedTicks] --> [TimescaleDB market_ticks] (90d retention, compressed after 7d)
      --> [Candle aggregation] --> [Kafka: candles1m/5m/15m] --> [TimescaleDB market_candles_1m] (compressed after 30d)
                                                              --> [Kafka: historicalArchive] --> [Flink: DataLakeArchiveJob]
                                                                                                    --> [Iceberg historical.candles on Garage/S3]
                                                                                                    --> [IcebergCompactionJob] (NOT YET OPERATIONALLY SCHEDULED)

[Historical Backfill API] --> [BackfillTaskCoordinator/BackfillWorker] --(chunked, checkpointed, rate-limited provider REST calls)
      --> [TimescaleDB market_candles_1m] (upsert, LIVE-protected)
      --> [historical_coverage_ledger] (currently decoupled reconciliation — PROPOSED: wire to job completion)
      --> [DatasetManifest (manual publish)] --> [Kafka: datasetManifest topic] (PROPOSED: auto-publish on completion)

PROPOSED (additive, not yet approved):
[Daily instrument-master sync] --> [NEW: provider_instrument_master_snapshots] (point-in-time archival, forward-looking only)
[Live WebSocket depth] --> [NEW: Kafka depth topic] --> [NEW/parallel Flink job] --> [NEW Iceberg depth table] (requires approval)
```

## 7. Service boundary confirmation

No changes proposed to S1/S2/S3 boundaries. All proposed additions are internal to S1 (ingestion, identity, storage, manifest). Downstream consumption changes (if any, e.g. richer manifest fields) are additive to the existing Kafka contract and do not require S2/S3 to adopt them immediately — old consumers continue to receive the existing field set.
