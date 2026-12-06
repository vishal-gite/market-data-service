# Phase 2 Closure Report — Historical Data Provider Feasibility, API Validation & Coverage Proof

**Status:** Final synthesis document for Phase 2. Written directly (not
delegated). **No application source code, configuration, database schema,
Kafka topic, or dependency was modified at any point during Phase 2.**

**Date:** 2026-11-21

---

## 1. Deliverables completed (A–L)

| ID | File | Author | Status |
|---|---|---|---|
| A | `docs/HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md` | background agent | Complete |
| B | `docs/DHAN_ENDPOINT_VALIDATION_REPORT.md` | background agent | Complete |
| C | `docs/EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` | background agent | Complete |
| D | `docs/HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` | background agent | Complete |
| E | `docs/HISTORICAL_DATA_SAMPLE_VALIDATION.md` | background agent | Complete |
| F | `docs/HISTORICAL_BACKFILL_FEASIBILITY.md` | background agent | Complete |
| G | `docs/HISTORICAL_STORAGE_AND_VOLUME_VALIDATION.md` | background agent | Complete |
| H | `docs/S2_S3_DATA_AVAILABILITY_ASSESSMENT.md` | background agent | Complete |
| I | `docs/HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md` | background agent | Complete |
| J | `docs/PHASE_2_ARCHITECTURE_COMPATIBILITY_REPORT.md` | background agent | Complete |
| K | `docs/PHASE_2_DECISION_REGISTER.md` | written directly | Complete |
| L | this document | written directly | Complete |

All 12 deliverables exist on disk and were verified via direct file read before
this closure report was written.

---

## 2. Test/investigation results summary

**Credential-dependent tests:** 5 distinct test specs were identified across
Dhan, Kite, and Angel One (90-day window semantics, expired-contract rejection
behavior, rolling-option live response, expired Kite token retrievability,
Angel One docs-portal content). **All 5 are marked `BLOCKED` — none is marked
`VERIFIED`.** No credentials were fabricated, requested to be hardcoded, or
assumed. See `PHASE_2_DECISION_REGISTER.md` §4 for the full table.

**Credential-independent investigation:** Completed in full. Every provider's
official/published documentation (Kite Connect v3 docs, Dhan's live OpenAPI
spec at `api.dhan.co/v2/v3/api-docs`, Angel One's GitHub-hosted SDK READMEs and
public instrument-master JSON) was fetched live in this session and cited by
URL. Where a source could not be reached (`dhanhq.co/docs/v2/` — network-level
block; `smartapi.angelbroking.com/docs/*` — unrenderable JS SPA;
`nseindia.com` — network-level block), this is recorded explicitly as a
**sourcing limitation**, never as a negative capability finding and never
worked around by fabrication.

**Capability matrix tally (Deliverable A, 48 cells = 16 categories × 3 providers):**

| Status | DhanHQ | Kite Connect | Angel One | Total |
|---|---|---|---|---|
| VERIFIED | 0 | 0 | 0 | 0 |
| CONDITIONALLY_VERIFIED | 0 | 5 | 0 | 5 |
| DOCUMENTED_NOT_LIVE_VERIFIED | 2 | 2 | 1 | 5 |
| UNVERIFIED | 1 | 0 | 12 | 13 |
| BLOCKED | 0 | 0 | 0 | 0 |
| NOT_SUPPORTED | 12 | 7 | 1 | 20 |
| NOT_APPLICABLE | 1 | 2 | 2 | 5 |

No cell reached `VERIFIED` or `BLOCKED` in the matrix — expected and correct,
since no credentials exist in this environment and `BLOCKED` in the matrix was
reserved for cells where even documentation access failed outright (the
unreachable items were instead resolved via alternate official sources where
possible, hence the `UNVERIFIED`/`DOCUMENTED_NOT_LIVE_VERIFIED` distribution).

---

## 3. Key findings, by topic

### 3.1 Dhan endpoint validation (B)
- No option-chain, market-depth, or instrument-master REST endpoint exists
  anywhere in Dhan's live OpenAPI spec. The "instrument master" this repo uses
  is an unauthenticated CSV, outside the OpenAPI document entirely.
- The repo's own 90-day intraday chunking constant is **not** a documented
  Dhan limit — it is a repo-side constant, correctly flagged `UNVERIFIED`
  against Dhan's own docs.
- Exact-strike expired-option history is blocked by this repo's own
  `DhanHistoricalClient.fetchCandles()` guard, not by a Dhan API restriction.

### 3.2 Exact-contract vs. rolling vs. chain-snapshot options (C)
- Four distinct dataset shapes were defined precisely to prevent conflation
  (a recurring risk flagged since Phase 1).
- **No provider currently delivers exact-contract historical options data** —
  Dhan is blocked by an unresolvable `securityId` for expired contracts (no
  historical scrip-master archive exists in the repo); Kite is blocked by
  absent pre-expiry token caching; Angel One has zero historical-options
  client code in the repository at all.

### 3.3 Microstructure provider analysis (D) & sample validation (E)
- Kite and Dhan's own documentation both explicitly confirm depth and
  trade-level data exist **only** inside live WebSocket packets — never in a
  historical/backfill endpoint. Angel One's equivalent claim is `UNVERIFIED`
  (docs portal unreachable), not assumed to match.
- Only 2 real, officially-published sample payloads were found and quoted
  verbatim (Kite and Dhan historical-candle arrays); 8 other dataset
  categories (live tick/depth, Angel One responses, all OBI/TFI/microprice
  values) are recorded as `NO SAMPLE AVAILABLE` rather than fabricated.

### 3.4 Backfill feasibility & storage/volume (F, G)
- Total estimated 5-year backfill duration across all genuinely feasible
  categories (underlying, futures, exact-contract options where later
  enabled, reference data), sharing Kite's single rate limiter: **≈4.34 hours
  at the default 3 req/s** (≈1.30 hours at Kite's validated max of 10 req/s).
- Rolling-ATM options backfill is `BLOCKED` (unimplemented in the repo, and
  Dhan is deactivated by operator policy). Option-chain snapshots are
  `NOT_SUPPORTED` (no number given — nothing to estimate).
- True backfillable 5-year storage volume: **≈6.0 GB raw / ≈1.51 GB Parquet**
  (Scenario A/B). The largest number in the entire report, ≈562.5 GB raw
  (≈140.6 GB Parquet), is an explicitly labeled **forward-looking projection**
  for continuous live microstructure capture (Scenario C) — not a historical
  backfill volume, and must not be read as one.

### 3.5 S2/S3 data availability by forecast horizon (H)
- The **5-minute ML forecasting horizon is the most at-risk**: 4 of 5 PDF
  §8.2 features need historical depth/trade data Service 1 never archives and
  cannot retroactively reconstruct. 30m/60m horizons are comparatively solid.
- The single most critical S2 input gap is the **risk-free rate** — a
  `NOT_SUPPORTED`, zero-ingestion-path gap that blocks pricing/Greeks
  computation at **every** horizon, a broader blocker than the microstructure
  gap (which affects only a feature subset).

### 3.6 Provider gaps, alternatives & architecture compatibility (I, J)
- Six gap categories were confirmed `NOT_SUPPORTED` across all three
  providers: exact-strike expired options beyond ATM-relative bands,
  historical chain snapshots, historical bid/ask, historical depth, historical
  trade-level data, and Level-3/colocation feeds (structurally out of reach of
  a broker-API architecture regardless of configuration).
- No third-party vendor (GDFL, TrueData) was confirmed, from reachable public
  pages, to close any of these gaps; `nseindia.com` was unreachable from this
  environment and remains an unverified, `BLOCKED` lead, not a ruled-out option.
- **The only concretely actionable Phase 2 finding:** extending the existing
  Phase 7 `flink-datalake/` pipeline to also archive live-forward tick/depth
  data would require genuinely new source code (new publisher, new Iceberg
  schema, new capacity sizing) — explicitly deferred as future work, not
  performed in this phase.
- No architectural blocker requires an immediate source-code change. The V11
  canonical-instrument identity model remains confirmed-compatible with any
  future provider addition without schema changes (data-loading work only).

---

## 4. Unresolved blockers

| Blocker | Nature | Carried forward to |
|---|---|---|
| No live Dhan/Kite/Angel One credentials in this environment | Environmental | All 5 credential-backed test specs in `PHASE_2_DECISION_REGISTER.md` §4 |
| `dhanhq.co/docs/v2/` unreachable (network-level block) | Environmental | Re-attempt from an unrestricted network if deeper prose-doc detail is needed |
| `smartapi.angelbroking.com/docs/*` is an unrenderable JS SPA | Environmental | Angel One capability rows remain `UNVERIFIED`, not `NOT_SUPPORTED` |
| `nseindia.com` unreachable (network-level block) | Environmental | NSE-direct historical data product remains an unconfirmed, non-ruled-out lead |
| No historical scrip-master archive (Dhan) / no pre-expiry token cache (Kite) | Engineering gap, not a provider limitation | D2 in decision register — future work, not approved |
| `OrderBookDepth` cannot express "levels actually supplied" | Pre-existing schema gap (Phase 1) | Precondition for D7 (live microstructure archival), still unresolved |
| Risk-free-rate ingestion path does not exist | Data gap | D8 in decision register — escalated as highest-priority S2 blocker |

---

## 5. Approved decisions (this phase)

Only documentation-level decisions were made or approved in Phase 2 itself —
no infrastructure, schema, or provider-activation change was approved. The 10
numbered decisions (D1–D10) are recorded in full in
`docs/PHASE_2_DECISION_REGISTER.md` §2, each with evidence and an explicit
upgrade path. None requires immediate action; five (D1, D6, D7, D2-action,
D8-action) are flagged in §3 of that register as requiring explicit
human/architecture-board approval before any Phase 3 implementation.

---

## 6. Evidence quality

- Every Dhan finding traces to a live fetch of `api.dhan.co/v2/v3/api-docs`
  (re-fetched independently by multiple agents, cross-checked against repo
  source) — `OFFICIAL-DOC` + `SOURCE` evidence throughout.
- Every Kite finding traces to live fetches of `kite.trade/docs/connect/v3/*`
  pages, quoted verbatim where response schemas are shown.
- Angel One evidence is weaker by necessity (interactive docs portal
  unreachable) but every claim is sourced from genuine Angel-One-authored
  artifacts (GitHub SDK READMEs, the live instrument-master JSON feed) — never
  third-party blogs, and the sourcing limitation is stated, not hidden.
- Zero `LIVE-API-RESPONSE` or `TEST-RESULT` evidence exists anywhere in Phase
  2 — fully consistent with "no credentials available," and no deliverable
  attempted to substitute a weaker evidence type for a stronger one.
- No fabricated sample payload, benchmark number, or endpoint behavior appears
  anywhere; all unresolvable items are explicitly `NO SAMPLE AVAILABLE`,
  `UNVERIFIED`, or `BLOCKED`.

---

## 7. Source-code modification confirmation

**Zero application source code, build files, Dockerfiles, database schemas,
migrations, Kafka topic configurations, or dependencies were modified during
Phase 2.** Every one of the 12 deliverables is a new or updated Markdown file
under `docs/`. This was confirmed by each contributing agent individually (all
explicitly state "documentation-only, no source changes") and re-confirmed by
direct inspection of the deliverable files during this closure synthesis.

---

## 8. Final Phase 2 verdict

**PHASE 2 INVESTIGATION COMPLETE.**

Within this verdict, the underlying data-feasibility conclusion is:

**HISTORICAL DATA REQUIREMENTS ARE PARTIALLY FEASIBLE**, specifically:
- Underlying/index, futures, and reference-data historical backfill: feasible
  today (Kite, with Dhan as a currently-deactivated secondary path).
- Exact-contract expired-options history: not feasible today; feasible only
  after new (unapproved) engineering work (persistent scrip-master archive +
  pre-expiry token caching).
- Historical option-chain snapshots, bid/ask, depth, and trade-level/
  microstructure data: not feasible for **past** dates from any investigated
  source, under any provider or engineering change — a structural, permanent
  ceiling. Only continuous **live-forward** archival (unapproved future work)
  can prevent recurrence of this gap.

This is distinct from, and must not be read as, either "fully feasible" or
"blocked" — both would misstate the evidence. Credential-backed live
verification of Dhan/Kite/Angel One remains **pending** and is listed exactly
in `PHASE_2_DECISION_REGISTER.md` §4; this verdict does not depend on that
pending verification, since every claim above rests on official documentation
and/or direct source-code inspection, not on an assumed live-credential
outcome.

---

## 9. Exact inputs required before Phase 3

1. **Explicit approval** (human/architecture-board) for any of the five items
   listed in `PHASE_2_DECISION_REGISTER.md` §3 — none should be assumed.
2. **Dhan, Kite, and/or Angel One sandbox credentials**, if credential-backed
   live verification of the 5 pending test specs is desired before Phase 3
   begins (not strictly required to start Phase 3, but required to upgrade
   any `DOCUMENTED_NOT_LIVE_VERIFIED`/`UNVERIFIED` item to `VERIFIED`).
3. **A decision on D8** (risk-free-rate feed sourcing) — this is the single
   highest-priority gap identified across both phases for S2 correctness and
   should be prioritized independently of any provider-onboarding decision.
4. **A working path to `smartapi.angelbroking.com/docs/*`** (e.g., a
   JS-rendering-capable fetch environment) if Angel One's true capability
   (currently 13/16 `UNVERIFIED`) needs to be resolved before any Angel
   One-dependent decision.

---

Phase 2 remediation and investigation is complete. **Stopping here per
instruction. Awaiting explicit approval before any Phase 3 work begins.**
