# Phase 2 Architecture Compatibility Report (Service 1)

**Status of this document:** NEW. Documentation-only; no source code, configuration,
migration, or Kafka topic was changed to produce it. This report assesses
compatibility of the Phase 2 findings recorded in
`docs\HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md` (Deliverable I, this same phase)
with the **existing, already-implemented** Service 1 architecture. No redesign is
proposed. Where a sibling Phase 2 deliverable (`EXACT_CONTRACT_OPTIONS_FEASIBILITY.md`,
`HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md`, `DHAN_ENDPOINT_VALIDATION_REPORT.md`)
does not exist in the repository as of this writing (confirmed — none were found),
this report falls back to Phase 1's architecture documents
(`HISTORICAL_TARGET_ARCHITECTURE.md`, `HISTORICAL_ARCHITECTURE_DECISIONS.md`,
`HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md`, `S1_PHASE_7_DATA_LAKE.md`) as ground truth,
which is itself verified against source in those documents.

**What Phase 2 has established as feasible so far:** per Deliverable I, nothing new
is *implementable* today — every gap category investigated (exact-strike expired
options, historical option-chain snapshots, historical bid/ask/depth, historical
trade-level data) remains `NOT_SUPPORTED` by Dhan/Kite/Angel One, and no verified
third-party vendor (GDFL, TrueData) was confirmed, from public pages alone, to close
any of those specific gaps. The only concretely actionable Phase 2 finding is
§2.4 of Deliverable I: **a future live-forward microstructure archival extension**
to the existing Phase 7 data-lake pipeline. This report therefore focuses its
compatibility assessment on that one concrete finding, plus the general
multi-provider considerations from Deliverable I §3, against each named existing
component.

---

## 1. Compatibility matrix

| Existing component | Existing implementation (evidence) | Required behavior (per Phase 2 finding) | Difference | Evidence | Recommended resolution | Source change eventually required? |
|---|---|---|---|---|---|---|
| `ProviderCapabilityRegistry` (`com.marketdata.connectivity.provider`) | Source of truth for Kite/Dhan/Angel capability flags; `S1_PROVIDER_CAPABILITY_MATRIX.md` mirrors it exactly, including "Max depth levels decoded: 5 (Kite full-mode packets)." | No new capability flag is needed by Deliverable I's findings — no new provider is being activated. If a future live-tick microstructure-archival feature is built, it would be a *consumer* of existing live-tick data, not a new provider capability. | None at this time. | `S1_PROVIDER_CAPABILITY_MATRIX.md` | No change required for Deliverable I's findings as stated. If GDFL/TrueData were later onboarded as a genuine third provider (Deliverable I §2.2, explicitly unconfirmed), a new registry row/column would be required then — **future work, not performed now.** | Not required now; would be required only if a new provider is actually onboarded (not decided in this phase). |
| Dhan adapter (`DhanHistoricalClient`, `DhanInstrumentMapping`, `DhanRequestRateLimiter`) | Implemented but deactivated by operator policy; explicitly does not implement `/v2/charts/rollingoption` (`DHAN_HISTORICAL_API_COVERAGE.md` §2). | Deliverable I confirms (does not newly discover) that even if activated, Dhan cannot serve exact-strike expired-option history, option-chain snapshots, or historical bid/ask/depth/trade data. | None — Deliverable I's finding is fully consistent with the existing adapter's documented scope; no behavior gap was introduced. | `DHAN_HISTORICAL_API_COVERAGE.md` §3 | No action — confirms the adapter's current (non-)scope is already correctly reflected in documentation; no code change implied. | No. |
| Kite adapter (`KiteHistoricalClientImpl`) | Candle-only historical REST; no bid/ask, depth, option-chain, or trade-tick historical endpoint exists in Kite Connect at all (consistent across `S1_PROVIDER_CAPABILITY_MATRIX.md` and `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §14–16). | Same as Dhan — no behavior change implied by Deliverable I. | None. | `HISTORICAL_TARGET_ARCHITECTURE.md` §5 | No action. | No. |
| V11 canonical instrument identity (`canonical_instruments`, `provider_instrument_mappings`) + Kafka partition key (`CanonicalInstrumentIdResolver`, `PartitionKeyResolver`) | Already-wired, provider-agnostic identity model; confirmed live on both Java and Rust sides (`HISTORICAL_ARCHITECTURE_DECISIONS.md` §1). | Deliverable I §3 ("contract identity consistency") concludes this model is **already compatible in principle** with a hypothetical additional vendor — the schema supports N:1 `(provider, providerInstrumentId) → canonicalInstrumentId` mappings without a schema change. | None at the schema level. The gap is **operational data**, not architecture: a new vendor's full symbol/token cross-reference would need to be sourced and loaded — this is new mapping-data ingestion work, not a schema or code change. | `HISTORICAL_ARCHITECTURE_DECISIONS.md` §1.1; Deliverable I §3 row 1 | None now; flagged as future operational work *only if* a second vendor is actually onboarded (not decided in this phase). | No — existing schema already accommodates this; only data loading would be needed later. |
| PostgreSQL metadata / Flyway migrations (`V1`–`V12`) | `derivative_contracts`, `exchange_instruments`, `instrument_master_versions`, `historical_backfill_jobs` etc. — no risk-free-rate, dividend/corporate-action, or "levels actually supplied" column exists today. | None of Deliverable I's findings require a new PostgreSQL table — no vendor onboarding was approved in this phase. However, Deliverable I's microstructure finding (§2.4) implicitly assumes the *existing* documented schema gap (`OrderBookDepth`'s missing "levels actually supplied" field) would also need to be closed before a non-Kite-fixed-5-level depth source (any future vendor with variable-depth granularity) could be archived meaningfully. | **Pre-existing, already-documented gap** (not newly discovered here): `S1_DATA_DICTIONARY.md` §2 states `OrderBookDepth.empty()` cannot distinguish "0 levels supplied" from "5 levels, all empty/locked," and flags this must be fixed "before onboarding a broker like Dhan (20/200-level depth)." The same gap would block a future GDFL/TrueData depth integration if their depth granularity also differs from Kite's fixed 5. | `S1_DATA_DICTIONARY.md` §2, lines 38–49 | **Future work, not performed now:** add a `levelsSupplied` (or equivalent) integer field to `OrderBookDepth`/`DepthEntry` and a corresponding column if/when depth is persisted historically. This was already recommended in Phase 1 (`HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md`); Deliverable I does not add a new requirement, only reaffirms this pre-existing one is still a precondition for any live-forward depth archival. | **Yes, eventually** — but only if/when (a) a second depth-granularity provider is onboarded, or (b) live-tick depth archival (Deliverable I §2.4) is actually built. Not required for this documentation phase. |
| Risk-free-rate reference table (`risk_free_rate_reference`, PROPOSED in `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` §2.3) | Does not exist (`RECOMMENDED`, Phase 1). | Not touched by Deliverable I's findings — no vendor supplying risk-free-rate data was investigated or found in this phase. Listed here only because the task explicitly calls out this known schema gap as an example "potential blocker" to assess. | No new difference identified; status unchanged from Phase 1 (`RECOMMENDED`, not applied). | `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` §2.3 | No change in recommendation — remains a Phase 1 proposal pending approval, orthogonal to Deliverable I's provider-gap findings. | Yes, eventually, if approved — unrelated to this phase's findings, already tracked. |
| TimescaleDB (`market_candles_1m` hypertable, compression, `data_source`/`source_provider` provenance) | Single historical-candle store for both live- and backfill-derived rows; LIVE-vs-HISTORICAL upsert precedence already implemented (`JdbcHistoricalBackfillRepository`). | Deliverable I §3 ("duplicate resolution", "source precedence") identifies that a **second simultaneously-active historical provider** (not merely Dhan-as-a-fallback-to-Kite-master) would need historical-vs-historical precedence rules that do not exist today. | **Gap confirmed, not newly created:** today only one historical provider is active at a time by design (`marketdata.provider.historical-selection`), so this code path has never needed to resolve two different vendors' candles for the same bucket. | `HISTORICAL_TARGET_ARCHITECTURE.md` §5; Deliverable I §3 | **Future work, not performed now:** if a genuine second/third historical vendor is ever activated concurrently with Kite/Dhan, design and implement an explicit source-precedence policy (e.g., a precedence ranking column, or per-instrument/date-range precedence rules) before concurrent multi-provider historical ingestion is enabled. | Yes, eventually, if concurrent multi-provider historical ingestion is approved — not decided in this phase. |
| Redis | Not described as part of the historical pipeline in any Phase 1/Phase 2 document read (`HISTORICAL_TARGET_ARCHITECTURE.md` §6.2 mentions Redis only in the context of the PDF's own "Market Data Processing Engine" component diagram, as a *possible* live-tick pub/sub target, not something S1's historical path uses). | No Deliverable I finding touches Redis. | None identified. | `HISTORICAL_TARGET_ARCHITECTURE.md` §6 | No action. | No. |
| `flink-datalake/` module (Kafka → Flink → Parquet → Iceberg → Garage) | Archives **historical-backfill candle output only**; live-tick ingestion is explicitly out of scope today (`S1_PHASE_7_DATA_LAKE.md` §7, `HISTORICAL_TARGET_ARCHITECTURE.md` §3). | Deliverable I §2.4's only concrete, non-BLOCKED recommendation: extend this same pipeline to also consume live `NormalizedTick`/`OrderBookDepth` events, so that **future** bid/ask/depth/trade-level data can be archived (never backfilled retroactively). | **Direct architectural gap, confirmed by this report:** the existing `HistoricalArchiveEventPublisher` is wired only into `BackfillWorker`/`BackfillTaskCoordinator`; there is no equivalent publisher wired into the live WebSocket tick-ingestion path. The existing Iceberg schema (`HistoricalCandleIcebergSchema`) is candle-shaped (OHLCV+OI), not tick/depth-shaped — a new Iceberg table/schema (e.g., `historical.ticks` or `historical.depth`) would be needed, not a reuse of `historical.candles`. | `S1_PHASE_7_DATA_LAKE.md` §2, §7; `HISTORICAL_TARGET_ARCHITECTURE.md` §3 | **Future work, not performed now:** (1) define a new Iceberg table/Parquet schema for raw tick/depth records (distinct from the candle schema); (2) add a live-tick-side publisher analogous to `HistoricalArchiveEventPublisher`, fire-and-forget, with the same "never blocks live ingestion" guarantee already proven for the backfill path; (3) size Kafka/Flink/Garage capacity for materially higher tick-level (vs. candle-level) volume — a different throughput profile the existing sizing in `S1_PHASE_7_DATA_LAKE.md` was not built for. | **Yes** — this is the one finding in this phase whose resolution genuinely requires new source code (new publisher, new Iceberg schema, new Flink routing), clearly marked here as future work only. |
| Historical job architecture (`HistoricalBackfillJob`/`BackfillWorker`/`BackfillTaskCoordinator`, `S1_PHASE_6_HISTORICAL_INGESTION.md`) | Candle-only backfill; chunking, checkpointing, reconciliation already implemented per-job. | Deliverable I's findings do not require any change to the backfill-job model itself — no new backfillable data category was found (all investigated categories are `NOT_SUPPORTED` for backfill, by definition, since they do not exist historically at any provider). | None — this is a structural confirmation, not a gap. | `S1_PHASE_6_HISTORICAL_INGESTION.md` §1–§3 | No action. | No. |

---

## 2. Overall compatibility conclusion

- **No blocker identified requires an immediate source-code change.** Every gap
  category in Deliverable I was already `NOT_SUPPORTED`/`BLOCKED` before this phase
  began, and remains so — Phase 2 did not discover a newly-feasible capability that
  the existing architecture would need to be retrofitted to support right now.
- **One finding has a clear, concrete, and already-well-understood path to a future
  source-code change if the platform owner decides to pursue it:** extending the
  Phase 7 `flink-datalake/` pipeline to archive live-tick bid/ask/depth/trade-level
  data (never a historical backfill, only forward-looking), requiring (a) a new
  Iceberg/Parquet schema distinct from the candle schema, (b) a new live-tick-side
  publisher mirroring the existing `HistoricalArchiveEventPublisher` pattern, and
  (c) closing the pre-existing, already-documented `OrderBookDepth` "levels actually
  supplied" gap (`S1_DATA_DICTIONARY.md` §2) first, since any depth archive is
  meaningless without being able to express how many levels were actually captured.
- **Multi-vendor onboarding (GDFL/TrueData, if ever pursued) is architecturally
  compatible at the identity-schema level** (the V11 canonical-identity model
  already supports N:1 provider mappings without a schema change) **but requires new
  operational work** (mapping-data sourcing, historical-vs-historical source
  precedence, licensing/redistribution review) that does not exist today and is not
  a mere configuration flip — consistent with how onboarding Dhan as the *second*
  provider was already more involved than flag-flipping (it required its own
  mapping-against-Kite-master subsystem).
- All of the above are recorded as **future work recommendations only**; no source
  file, migration, or configuration was changed to produce this report.

**The single most important architecture compatibility finding:** the Phase 7
data-lake pipeline (`flink-datalake/`) archives historical-backfill candle output
only — it has no live-tick-side publisher and no tick/depth-shaped Iceberg schema —
so Deliverable I's one concrete, actionable recommendation (continuous live
microstructure archival, since historical bid/ask/depth/trade data cannot be
backfilled) would require genuinely new source code (new publisher + new schema),
not a configuration change, and is explicitly deferred as future work pending
platform-owner approval.
