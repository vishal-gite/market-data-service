# Phase 2 Decision Register — Historical Data Provider Feasibility (Service 1)

**Status:** Synthesis document. Written directly (not delegated) after all 10
investigative Phase 2 deliverables (A–J) completed. **No source code, schema,
Kafka configuration, or dependency was changed to produce this register.**

**Date:** 2026-11-21

**Classification scheme (per Phase 2 mandate, 7 labels):**
`VERIFIED` / `CONDITIONALLY_VERIFIED` / `DOCUMENTED_NOT_LIVE_VERIFIED` /
`UNVERIFIED` / `BLOCKED` / `NOT_SUPPORTED` / `NOT_APPLICABLE`

**Evidence taxonomy:** `SOURCE` / `OFFICIAL-DOC` / `LIVE-API-RESPONSE` /
`TEST-RESULT` / `ASSUMPTION` / `INFERENCE`. No `LIVE-API-RESPONSE` or
`TEST-RESULT` exists anywhere in Phase 2 — no broker credentials (Dhan, Kite,
or Angel One) were available in this environment at any point.

---

## 1. Purpose

This register consolidates every provider/dataset finding produced by
Deliverables A–J into a single set of **decisions** — what is adopted, what is
rejected, what is deferred, and what remains blocked pending external input —
each with its classification, evidence pointer, and the specific action (if
any) required before the decision can be upgraded to `VERIFIED`.

---

## 2. Decisions

### D1 — Dhan historical REST remains deactivated by operator policy

**Decision:** RETAIN current policy (Dhan implemented in code, disabled via
`provider.dhan.max-requests-per-second: 0` default).
**Classification:** `DOCUMENTED_NOT_LIVE_VERIFIED` (endpoints exist and are
schema-complete per Dhan's own OpenAPI spec; never exercised live).
**Evidence:** `DHAN_ENDPOINT_VALIDATION_REPORT.md` §2; `S1_PROVIDER_CAPABILITY_MATRIX.md`.
**Rationale:** Phase 2 found no new capability or urgency that would justify
overriding the existing operator mandate. No change recommended.
**Action to upgrade:** Operator decision to reactivate, independent of this
investigation; if reactivated, execute the `BLOCKED` live test specs recorded
in `DHAN_ENDPOINT_VALIDATION_REPORT.md` (90-day window semantics, expired-contract
rejection behavior) before trusting it in production.

### D2 — Exact-strike expired-option historical data is NOT achievable today, on any provider

**Decision:** REJECT as a near-term capability; do not plan product/ML features
around it.
**Classification:** `NOT_SUPPORTED` (Dhan: repo-side guard + unresolvable
`securityId` for expired contracts; Kite: requires pre-expiry token caching this
repo never performs; Angel One: no historical-options client exists in the
repo at all).
**Evidence:** `EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` §1–§3.
**Rationale:** The blocker is **not** a documented API restriction in two of
three cases — it is this repository's own instrument-mapping lifecycle (Dhan)
and absent token-caching (Kite). This is a genuine, closeable engineering gap,
but closing it only enables **future** data capture; it can never retroactively
recover already-expired contracts from before such caching existed.
**Action to upgrade:** (Future work, not Phase 2) build a persistent
historical-scrip-master archive (Dhan) and a pre-expiry `instrument_token`
cache (Kite) so that *future* expiries remain queryable after they lapse.

### D3 — Historical option-chain snapshots are NOT_SUPPORTED by any investigated source

**Decision:** REJECT; remove from any near-term roadmap.
**Classification:** `NOT_SUPPORTED`.
**Evidence:** `HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md` §1 row 2;
`HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md`.
**Rationale:** No endpoint across Dhan/Kite/Angel One returns a full historical
strike-ladder at a past point in time; Dhan's rolling-option endpoint returns a
band-limited time series, not a snapshot.
**Action to upgrade:** None available from current providers. Would require a
genuinely new (unconfirmed) data vendor — see D6.

### D4 — Historical bid/ask, market depth, and trade-level data are structurally unrecoverable for past dates

**Decision:** ACCEPT as a permanent historical gap; redirect any related product
requirement toward **live-forward capture only**.
**Classification:** `NOT_SUPPORTED` (depth/trade-level), confirmed independently
by two separate Phase 2 agents (`HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md`
§1–§2, `HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md` §1 rows 3–6).
**Rationale:** Kite and Dhan's own documentation both confirm depth/trade data
exist only inside live WebSocket packets; neither offers a historical replay.
Angel One's equivalent claim is `UNVERIFIED` (docs portal unreachable) but no
evidence suggests it differs.
**Action to upgrade:** **One concrete, actionable recommendation exists**
(see D7) — build continuous live-tick/depth archival starting now. This can
never backfill years-old data; it only prevents the same gap from recurring
going forward.

### D5 — Service 1's canonical instrument identity model requires no change for Phase 2 findings

**Decision:** RETAIN (reaffirms Phase 1 Deliverable G; not re-litigated).
**Classification:** `VERIFIED` (already live in Kafka partition key, both
Java and Rust).
**Evidence:** `HISTORICAL_ARCHITECTURE_DECISIONS.md` §1; `PHASE_2_ARCHITECTURE_COMPATIBILITY_REPORT.md` row 4.
**Rationale:** The schema already supports N:1 `(provider, providerInstrumentId)
→ canonicalInstrumentId` mapping without modification; onboarding any new
vendor (hypothetical) would require new mapping **data**, not a schema change.
**Action to upgrade:** None required.

### D6 — No third-party vendor (GDFL, TrueData, NSE direct) is confirmed to close any identified gap

**Decision:** DEFER — do not procure any vendor contract based on Phase 2 alone.
**Classification:** `UNVERIFIED` (GDFL/TrueData: public marketing pages
describe live/real-time products, not confirmed historical tick/depth
archives) / `BLOCKED` (NSE direct — `nseindia.com` unreachable from this
environment; a specific network-level block, not a negative finding).
**Evidence:** `HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md` §2.
**Rationale:** Per the task's explicit rule, a vendor may only be named from a
real, currently-reachable public source actually fetched in this session — no
vendor met the bar for "confirmed to sell historical microstructure data."
**Action to upgrade:** Direct commercial inquiry/trial API access to GDFL
and/or TrueData (outside this environment's network reach), and a retry of
`nseindia.com` from an unrestricted network, before any procurement decision.

### D7 — Live-forward microstructure archival is the single actionable Phase 2 recommendation

**Decision:** RECOMMEND as future work; NOT approved or scheduled by this
Phase 2 investigation (documentation-only scope).
**Classification:** `RECOMMENDED` equivalent — architecturally compatible, per
`PHASE_2_ARCHITECTURE_COMPATIBILITY_REPORT.md` row "flink-datalake module."
**Evidence:** `HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md` §2.4;
`PHASE_2_ARCHITECTURE_COMPATIBILITY_REPORT.md`.
**Rationale:** Requires new source code: a live-tick-side publisher analogous
to `HistoricalArchiveEventPublisher`, a new tick/depth-shaped Iceberg schema
(distinct from the existing candle schema), and capacity resizing of
Kafka/Flink/Garage for materially higher tick-level volume. **This is the only
finding in Phase 2 whose resolution genuinely requires new code** — explicitly
deferred, not performed.
**Precondition identified:** `OrderBookDepth`'s "levels actually supplied"
field gap (already flagged in Phase 1, `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md`)
must be closed first if any future provider has variable (non-fixed-5) depth
granularity.
**Action to upgrade:** Human/architecture-board approval required before
Phase 3 could implement this.

### D8 — Risk-free-rate ingestion remains the single most critical S2 blocking gap

**Decision:** ESCALATE — flag as the highest-priority unresolved input gap for
S2 pricing/Greeks, ahead of any microstructure or provider concern.
**Classification:** `NOT_SUPPORTED` (zero ingestion path exists; no RBI/FBIL/
T-bill feed in the repository today).
**Evidence:** `S2_S3_DATA_AVAILABILITY_ASSESSMENT.md`.
**Rationale:** Unlike microstructure (which only affects a subset of 5-minute
forecasting features), the risk-free-rate gap blocks **pricing and Greeks
computation outright at every S2 horizon** — it is a harder, broader blocker.
**Action to upgrade:** Source and onboard an RBI/FBIL/T-bill reference-rate
feed (RECOMMENDED schema already proposed in Phase 1
`HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` §2.3) — new work, not approved here.

### D9 — 5-minute ML forecasting horizon is the most at-risk S2/S3 consumer

**Decision:** FLAG for S3/product awareness; no architecture change proposed.
**Classification:** `UNVERIFIED`/`NOT_SUPPORTED` mix (4 of 5 PDF §8.2 features
for this horizon need historical depth/trade data Service 1 never archives or
can reconstruct retroactively).
**Evidence:** `S2_S3_DATA_AVAILABILITY_ASSESSMENT.md`.
**Rationale:** Only futures-basis velocity is genuinely computable today for
the 5-minute horizon; 30m/60m horizons are comparatively solid.
**Action to upgrade:** Contingent on D7 (live-forward microstructure capture)
maturing enough history to backtest — a multi-month/year lead time, not
immediate.

### D10 — Angel One SmartAPI coverage remains largely UNVERIFIED due to an unreachable documentation portal, not a negative capability finding

**Decision:** DO NOT treat Angel One's high `UNVERIFIED` count as equivalent to
`NOT_SUPPORTED`; re-investigate if/when the docs portal becomes reachable or
credentials are obtained.
**Classification:** `UNVERIFIED` (13 of 16 capability-matrix cells).
**Evidence:** `HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md`; `HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` §4.
**Rationale:** `smartapi.angelbroking.com/docs/*` is a client-rendered SPA that
returned only an empty HTML shell in this sandboxed environment, both via
direct fetch and Wayback Machine snapshot. This is a **sourcing limitation**,
explicitly not a capability judgment.
**Action to upgrade:** Fetch via a JS-rendering-capable environment, or obtain
Angel One sandbox credentials, then re-run the capability matrix rows.

---

## 3. Items requiring explicit human/architecture-board approval before any Phase 3 action

| # | Item | Why approval is required |
|---|---|---|
| 1 | D1 — Reactivating Dhan historical ingestion | Overrides an existing operator policy/mandate; must be an explicit, not inferred, decision. |
| 2 | D6 — Procuring a third-party data vendor (GDFL/TrueData/NSE direct) | Commercial/contractual decision outside engineering scope; also currently unverified from this environment. |
| 3 | D7 — Building live-forward microstructure archival | New source code, new Iceberg schema, new Kafka/Flink capacity — a genuine Phase 3-scale implementation decision. |
| 4 | D2 action — Persistent historical scrip-master archive + Kite pre-expiry token caching | New source code and new storage; needed only if exact-contract options history is a validated product priority. |
| 5 | D8 action — Risk-free-rate feed onboarding | New external data dependency and schema addition; affects S2 pricing correctness. |

---

## 4. Pending credential-backed validation (carried forward from all Deliverables)

| Provider | Test | Source deliverable |
|---|---|---|
| Dhan | 90-day intraday window / `toDate` inclusive-exclusive semantics | `DHAN_ENDPOINT_VALIDATION_REPORT.md` |
| Dhan | Server-side behavior when requesting an already-expired CE/PE/FUT via `/v2/charts/historical` (bypassing the repo-side guard) | `DHAN_ENDPOINT_VALIDATION_REPORT.md` |
| Dhan | `/v2/charts/rollingoption` live response sample | `EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` |
| Kite | Expired `instrument_token` retrievability without pre-expiry caching | `EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` |
| Angel One | Full SmartAPI docs portal content (depth levels, rate limits, historical lookback window) | `HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md`, `HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` |

All five remain `BLOCKED — <PROVIDER> CREDENTIALS NOT PROVIDED` (or, for Angel
One's docs portal, `BLOCKED — DOCS PORTAL UNREACHABLE`). None is marked
`VERIFIED` anywhere in Phase 2.

---

## 5. Explicitly NOT decided in this register

- No provider's rate-limit configuration was changed.
- No new table, column, or Flyway migration was created or applied.
- No Kafka topic, schema, or event contract was created or applied.
- No vendor contract was initiated.
- No Phase 3 implementation work began.
