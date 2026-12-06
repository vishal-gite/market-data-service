# Historical Provider Gap and Alternatives — Phase 2 (Service 1)

**Status of this document:** NEW. Documentation-only; no source code, configuration,
or data was modified to produce it. No provider credentials are available in this
environment — no vendor capability below is confirmed by a live API call or a
received sample payload unless explicitly labeled `LIVE-API-RESPONSE` (none are).

**Relationship to sibling Phase 2 documents:** `docs\EXACT_CONTRACT_OPTIONS_FEASIBILITY.md`,
`docs\HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md`, and
`docs\DHAN_ENDPOINT_VALIDATION_REPORT.md` do **not exist** in this repository at the
time of writing (confirmed via directory listing before starting this document). This
document therefore performs its own independent investigation rather than reusing
prior findings, but it does reuse — and cites — the closed, substantive Phase 1
investigation already on disk in `docs\DHAN_HISTORICAL_API_COVERAGE.md` (Dhan's
`/v2/charts/rollingoption` OpenAPI spec analysis) and the classification rows in
`docs\HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §14–§17, rather than re-deriving them
from scratch.

---

## 1. Confirmed gap categories (from `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` and `DHAN_HISTORICAL_API_COVERAGE.md`)

| # | Category | Classification (source) | Source citation |
|---|---|---|---|
| 1 | Exact-contract (arbitrary absolute strike) expired-options history, beyond an ATM-relative strike band | `NOT_SUPPORTED` [SOURCE] | `DHAN_HISTORICAL_API_COVERAGE.md` §3(b): Dhan's own documented `/v2/charts/rollingoption` request schema accepts only `strike ∈ {ATM, ATM±3~3, ATM±10~10}` — no absolute-strike parameter exists in the fetched OpenAPI spec for any chart endpoint. This repository's implemented `/charts/historical`/`/charts/intraday` clients additionally refuse any CE/PE/FUT request whose expiry is already in the past (`DhanHistoricalClient.fetchCandles()`), independent of the strike-band question. |
| 2 | Historical option-chain snapshots (all strikes, both CE/PE, for one expiry, at one historical point in time) | `NOT_SUPPORTED` [SOURCE] | `DHAN_HISTORICAL_API_COVERAGE.md` §3(c): no endpoint in Dhan's fetched spec returns a full-chain snapshot; `/v2/charts/rollingoption` returns only a time series of a band-limited strike subset. `S1_PROVIDER_CAPABILITY_MATRIX.md` confirms Kite has no equivalent historical option-chain endpoint implemented, and Angel One has zero implementation. |
| 3 | Historical bid/ask (Level-1 quote history) | `NOT_SUPPORTED` [SOURCE] | `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §14: "No historical bid/ask time series exists at all — only live-tick depth." `DHAN_HISTORICAL_API_COVERAGE.md` §3(d): none of Dhan's three chart-endpoint response schemas contain a bid/ask field. |
| 4 | Historical market depth (5-level, or any level count) | `NOT_SUPPORTED` [SOURCE] | `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §15: depth is "a live-tick concept — historical candle backfill does not carry bid/ask (only OHLCV+OI)." |
| 5 | Historical trade-level (tick-by-tick execution/print) data | `NOT_SUPPORTED` [SOURCE] | `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §16: "Live-tick only (candle OHLC is the historical substitute)." `DHAN_HISTORICAL_API_COVERAGE.md` §3(e): no trade-tick-level historical endpoint found in Dhan's Data API paths; the only `/trades*` endpoints found are the authenticated account's own order/trade-book endpoints, a different capability. |
| 6 | Level-3 / colocation-feed order book | `NOT_SUPPORTED` [SOURCE] | `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §15: "a fundamentally different connectivity tier (direct exchange colocation vs. broker WebSocket) that Service 1's current Kite/Dhan broker-API architecture cannot provide regardless of configuration." |

These six rows match the categories named in the task description
("exact-contract expired-options history beyond ATM-relative bands, historical
option-chain snapshots, historical bid/ask/depth, historical trade-level data") —
confirmed, not contradicted, by the existing Phase 1 documents. No new category was
found that those documents missed.

---

## 2. Alternative-vendor investigation (per category)

### 2.1 Method and constraint

Per the task's explicit constraint, a provider is named here **only if** a real,
current, publicly reachable product/docs page was fetched in this session and is
cited below. `nseindia.com` (all paths attempted, including its root domain) was
**unreachable from this environment** — the fetch tool reported the resolved address
as blocked (the same category of network restriction already documented in
`DHAN_HISTORICAL_API_COVERAGE.md` §0 for `dhanhq.co/docs/v2`, a different host
blocked for a different, DNS-level reason). Consequently, **NSE's own historical
data products (NSE Data & Analytics Ltd. / "NSE Data & Analytics" datasets) could
not be independently verified in this session** — this is an environment network
limitation, not a finding that no such product exists; it is recorded here as
`BLOCKED` (external dependency: outbound network access to nseindia.com), not as
`NOT_SUPPORTED`.

### 2.2 Verified real alternative vendors (cited, public pages fetched this session)

Two real, named, currently operating Indian market-data vendors were found and their
product pages fetched directly:

- **Global Datafeeds (GDFL)** — `https://globaldatafeeds.in/` (fetched) and
  `https://globaldatafeeds.in/apis/` (fetched), [OFFICIAL-DOC]. Self-described as "an
  authorized real-time data vendor of Indian Stock Exchanges NSE, NFO, CDS, MCX, BSE,
  BFO, NCDEX." Its WebSocket and RESTful API pages both list, verbatim, "Available
  Data: Real-time, historical, snapshot, delayed, end-of-day, entire exchange,
  **option-chain**, option greeks," explicitly covering NFO/BFO (NSE/BSE Futures &
  Options segments).
- **TrueData** — `https://truedata.in/` (fetched), [OFFICIAL-DOC]. Self-described
  product line explicitly targets "F&O traders — Option chains & OI" and advertises
  "Real-time & historical market data" with "full option chains, OI, India VIX, F&O
  depth" among its real-time feature set.

**What is and is not verified about these two vendors, stated explicitly:**

- [OFFICIAL-DOC, VERIFIED]: Both vendors are real, currently operating, and publicly
  advertise historical data and option-chain data products covering NSE/BSE F&O
  segments.
- [UNVERIFIED]: Neither vendor's public marketing/landing pages fetched in this
  session state, at the level of detail needed to confirm or deny, whether their
  **historical** product includes (a) an arbitrary-absolute-strike expired-contract
  query (vs. an ATM-relative band, as Dhan is limited to), (b) **historical** bid/ask
  or multi-level depth time series (as opposed to live-only depth, which both
  vendors do advertise), or (c) raw trade-level tick history as opposed to
  OHLC/tick-sampled data. Their documentation portals
  (`globaldatafeeds.in/global-datafeeds-apis/documentation-support/...`) were linked
  from the pages fetched but not themselves fetched in this session (would require
  a deeper, dedicated follow-up fetch of the actual API reference, and in GDFL's and
  TrueData's cases, likely an account/trial login for the full historical-tick
  documentation).
- **Pricing: quotation required** for both vendors — neither page published a public
  price list for the historical/option-chain data products; both present "take a
  free trial" / "contact sales" calls to action instead of a rate card.
- **No claim is made here that either vendor's historical product actually closes
  gap categories 1–6 above.** This document identifies them as *verified-real,
  named, licensed Indian data vendors worth a dedicated follow-up technical
  evaluation* (fetching their actual API reference docs, under NDA/trial access if
  needed) — not as a confirmed solution.

### 2.3 Categories with no verified alternative identified

For gap categories **3 (historical bid/ask)**, **4 (historical depth)**, **5
(historical trade-level data)**, and **6 (Level-3/colocation order book)**:

**No verified alternative provider identified in this investigation** that
publicly, specifically documents selling multi-year **historical** (not live-only)
tick-by-tick bid/ask, depth, or trade-level order-flow data for the Indian
derivatives market, reachable from this environment. GDFL and TrueData's public
pages advertise live/real-time depth and option-chain capability, not confirmed
historical depth/trade-tick archives; their actual data-dictionary/documentation
pages were not fetched (see §2.2). This is stated explicitly per the task's
instruction not to invent a provider where none was verified — the correct next
step is a dedicated technical evaluation of GDFL's and TrueData's full API
documentation (requires account/trial access, which this environment lacks), not a
documentation-only conclusion that such a product exists.

### 2.4 Microstructure (bid/ask, depth, trade-level): the explicit, structural finding

Independent of vendor search results, there is a structural fact that no vendor
search can change, stated plainly per the task's explicit instruction:

> **Live archival can create future historical data; it cannot recreate missing
> historical order-book or trade events from years ago.**

Concretely for this platform:

- Service 1's Phase 7 data lake (`docs\S1_PHASE_7_DATA_LAKE.md`) archives
  **historical-backfill candle output only** — "Only the historical backfill path
  archives today, not live tick ingestion" (§7 of that document, [SOURCE]). Even if
  live-tick archival of depth/bid-ask/trade-level data were added to the data lake
  going forward, it would only begin accumulating a genuine historical microstructure
  record **from the day it is deployed onward** — it cannot backfill the years of
  already-elapsed market microstructure that occurred before that deployment date.
- Any vendor (Dhan, GDFL, TrueData, NSE Data & Analytics, or any other) can, at best,
  either (a) sell a dataset they themselves have been continuously archiving since
  some past start date (in which case Service 1's own coverage is bounded by when
  that vendor started collecting, not by when Service 1 licenses it), or (b)
  reconstruct a synthetic/approximate order-book from trade prints and other public
  data — which this document explicitly does **not** treat as a substitute for real
  historical order-book/trade events, per the task's constraint against proposing
  synthetic reconstruction as a substitute for missing historical source data.
- **Recommended action, clearly marked as not performed now:** if microstructure
  backtesting over *future* dates is a genuine product requirement, the only
  non-blocked path is to design and deploy continuous live-tick depth/bid-ask/trade
  archival (extending the existing Phase 7 Flink/Iceberg pipeline to also consume
  live `NormalizedTick`/`OrderBookDepth` events, not only historical-backfill
  candles) starting now, accepting that no historical backfill before the
  deployment date will ever exist for this data category. This is a future-work
  recommendation, not a current gap that any vendor contract can close.

---

## 3. Multi-provider assessment (where more than one vendor would be needed)

Even restricting scope to candle-level OHLC/volume/OI data that IS already
historically available (the opposite of the NOT_SUPPORTED categories above), any
future decision to add a second historical source (e.g., GDFL or TrueData
supplementing or replacing Kite/Dhan) must address the following, each assessed
against the current, already-implemented V11 canonical-identity architecture
(`docs\HISTORICAL_ARCHITECTURE_DECISIONS.md`):

| Concern | Current state (single-provider: Kite primary, Dhan deactivated) | What changes with a genuine second/third vendor | Evidence |
|---|---|---|---|
| **Contract identity consistency** | `CanonicalInstrumentIdGenerator` derives one canonical UUID from `exchange\|segment\|instrumentClass\|underlying\|expiryDate\|strikePrice\|optionType\|tradingSymbol`; `provider_instrument_mappings` already supports an N:1 `(provider, providerInstrumentId) → canonicalInstrumentId` mapping, so the identity model is already provider-agnostic by design. | A new vendor (GDFL/TrueData) would need its own `provider_instrument_mappings` rows populated from its own symbol/token scheme — the schema does not need to change, but the mapping **data** (a new provider's full instrument master cross-reference) would need to be sourced and loaded, which is new operational work, not a code change. | `HISTORICAL_ARCHITECTURE_DECISIONS.md` §1.1 |
| **Timestamp alignment** | Kite/Dhan both normalize to `TIMESTAMPTZ` (UTC) in storage; Dhan's OpenAPI spec documents two *different* epoch conventions across its own endpoints (1980-epoch for `/charts/historical`/`/intraday`, plain Unix for `/charts/rollingoption`) — already a known, documented ambiguity (`DHAN_HISTORICAL_API_COVERAGE.md` §1.3/§2). | A third vendor's timestamp convention (epoch base, resolution, timezone) would need the same kind of explicit per-endpoint verification Dhan already received — nothing in this repository currently generalizes that beyond `ApplicationProperties.TimestampUnit/TimestampEpoch`, which the Dhan coverage doc flags as "per-client-global, not per-endpoint" (a caveat that would need addressing, not newly introduced by this document). | `DHAN_HISTORICAL_API_COVERAGE.md` §2 |
| **Duplicate resolution** | `market_candles_1m` PK is `(bucket, instrument_token, timeframe)`; `data_source`/`source_provider` columns (`V7__historical_candle_provenance.sql`) exist specifically so LIVE vs HISTORICAL provenance can be distinguished, and application-level upsert logic in `JdbcHistoricalBackfillRepository` enforces LIVE-vs-HISTORICAL precedence. | A second historical vendor supplying the *same* candle for the *same* instrument/bucket as Kite/Dhan would be a new duplicate-resolution case the existing LIVE/HISTORICAL precedence logic does not cover today (it has no inter-provider historical-vs-historical precedence rule) — this is a genuine gap, not yet designed, flagged here as future work. | `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` §1.1; `S1_PHASE_6_HISTORICAL_INGESTION.md` |
| **Source precedence** | Only one historical provider is active at a time today (`marketdata.provider.historical-selection`), so precedence across simultaneously active historical providers has never been exercised. | A genuine multi-vendor setup would need an explicit, documented precedence policy (e.g., "prefer exchange-licensed vendor over broker REST API for pre-2020 data") — **not currently designed anywhere in this repository.** | `S1_PROVIDER_CAPABILITY_MATRIX.md` ("Historical REST candles" row) |
| **Historical symbol mapping** | `DhanInstrumentMapping` resolves Dhan's historical identity against the Kite instrument master (per `S1_PROVIDER_CAPABILITY_MATRIX.md`: "resolved via a mapping table against the Kite master") — i.e., even the existing second provider is not independent, it piggybacks on Kite's master. | A genuinely independent third-party vendor (GDFL/TrueData) would not have this convenient shortcut — their own symbol/token scheme for expired/delisted contracts over many years would need its own mapping table and historical-symbol-rename handling (e.g., NIFTY lot-size changes, stock splits/bonuses changing `tradingSymbol`), which is new work. | `S1_PROVIDER_CAPABILITY_MATRIX.md` |
| **Licensing / redistribution restrictions** | Not assessed in any existing document for Kite/Dhan; both are broker APIs whose terms of service are presumed (not verified in this session) to restrict redistribution to the licensed account holder's own use. | Exchange-licensed vendors (GDFL, TrueData, or NSE's own data products) typically carry **explicit, separately negotiated redistribution/usage-rights terms** that differ materially from a retail broker API's terms — this is exactly the kind of contractual detail that requires a signed agreement/quotation to confirm, which this environment cannot obtain. **Flagged as a mandatory legal/commercial review item before any second vendor is onboarded**, not something this document can close. | [ASSUMPTION] — no existing document in this repository addresses data-licensing terms at all; this is a newly identified gap in this document, not previously tracked. |

---

## 4. Summary table

| Gap category | Classification | Verified alternative found? | Next action |
|---|---|---|---|
| Exact-strike expired-options history | `NOT_SUPPORTED` (provider-level, Dhan) | No verified alternative provider identified in this investigation | Dedicated technical evaluation of GDFL/TrueData full API docs (requires trial/account access) |
| Historical option-chain snapshots | `NOT_SUPPORTED` | No verified alternative provider identified in this investigation | Same as above |
| Historical bid/ask | `NOT_SUPPORTED` | No verified alternative provider identified in this investigation | Same as above; separately, live-forward archival only (§2.4) |
| Historical market depth | `NOT_SUPPORTED` | No verified alternative provider identified in this investigation | Same as above; separately, live-forward archival only (§2.4) |
| Historical trade-level data | `NOT_SUPPORTED` | No verified alternative provider identified in this investigation | Same as above; separately, live-forward archival only (§2.4) |
| Level-3/colocation order book | `NOT_SUPPORTED` (architecturally, not a vendor question) | N/A — colocation is a direct-exchange connectivity tier, not a data-vendor product | Out of scope for a broker-API-based architecture; not resolvable by any data vendor |
| NSE's own historical data products | `BLOCKED` (network: `nseindia.com` unreachable from this environment) | Could not be checked this session | Retry from an environment with outbound access to `nseindia.com`, or request the NSE Data & Analytics product catalogue directly |

**The single most important unresolved gap:** historical bid/ask, market depth, and
trade-level order-flow data for the Indian options market — across Dhan (confirmed
absent from its documented chart-endpoint schemas), Kite (no historical depth
endpoint exists), and the two verified third-party vendors found in this session
(GDFL, TrueData, whose *historical* depth/tick-archive depth could not be confirmed
from their public pages) — remains unverified as obtainable from any named source,
and is structurally unrecoverable for past dates regardless of vendor: only
continuous live archival starting today can ever produce genuine historical
microstructure data going forward.
