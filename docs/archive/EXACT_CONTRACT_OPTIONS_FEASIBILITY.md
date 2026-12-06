# Exact-Contract vs. Rolling vs. Chain-Snapshot Historical Options Data — Feasibility (Phase 2)

**Date of this investigation:** 2026-11-21
**Scope:** Documentation-only. No source code was changed. This document distinguishes four
datasets that prior project documents sometimes blur together, and answers, per provider,
whether exact-contract (already-expired) option historical data is actually obtainable.

**Classification key used throughout:** `SOURCE` (this repo's own code, read directly),
`OFFICIAL-DOC` (provider-published documentation/OpenAPI spec/official SDK), `LIVE-API-RESPONSE`
(an actual response captured from a live, authenticated call — **none exist in this
investigation**), `TEST-RESULT` (a result from running this repo's own test suite),
`ASSUMPTION` (stated explicitly as unverified), `INFERENCE` (a conclusion drawn by combining two
or more `SOURCE`/`OFFICIAL-DOC` facts).

---

## 0. The four datasets, defined precisely (do not conflate)

| # | Dataset | Defining characteristic |
|---|---|---|
| 1 | **Exact-contract historical options data** | Caller addresses one specific, already-expired option contract by its own security/instrument identity (underlying + expiry date + strike + CE/PE) and receives that contract's own OHLC/volume/OI time series. |
| 2 | **ATM-relative rolling expired-options data** | Caller selects an expiry by relative ordinal (near/next/far) and a strike **band relative to ATM** (not an absolute strike); server returns a rolling window of strikes, not one addressed contract. Dhan's `/v2/charts/rollingoption` is the only endpoint of this shape found across all three providers. |
| 3 | **Historical option-chain snapshot** | A full strike-ladder (every strike, both CE and PE) as it existed at one past point in time — a cross-sectional snapshot, not a per-contract time series. |
| 4 | **Current option-chain snapshot only** | Same shape as #3 but **not historical** — live/real-time chain state only, with no point-in-time-in-the-past retrieval capability. Must never be counted as historical coverage. |

These are architecturally and contractually distinct capabilities. A provider that implements #2
has not thereby implemented #1 or #3. A provider that implements #4 has implemented none of #1–#3.

---

## 1. Dhan (DhanHQ v2)

### 1.1 Does `/v2/charts/historical` accept an EXPIRED option's security ID? (the key question)

**OFFICIAL-DOC** (from `https://api.dhan.co/v2/v3/api-docs`, the live OpenAPI 3.0.1 spec, quoted
in full in `docs/DHAN_HISTORICAL_API_COVERAGE.md` §1.4 from this engagement's Phase 2 Dhan
investigation): `POST /v2/charts/historical`'s request schema (`HistoricalChartsRequest`) takes
`securityId` (string), `exchangeSegment`, `instrument`, `expiryCode` (int32, **no enum
constraint published** on this operation), `oi` (boolean), `fromDate`/`toDate`. The spec's own
summary text states daily data is "available back upto the date of its inception" — **the
published schema itself contains no explicit guard rejecting an expired contract's
`securityId`.** Taken on its own, the documented request/response shape does not forbid
addressing an expired option contract directly, *if* a valid `securityId` for that expired
contract can be obtained.

**This is the entire question, reduced to one dependency: can an expired option contract's
`securityId` be resolved at all?**

### 1.2 The blocker: instrument-master resolvability of expired security IDs

**SOURCE** (`src/main/java/com/marketdata/instrument/dhan/DhanInstrumentMappingSyncService.java`,
read in full): this repo's only mechanism for populating Dhan `securityId` mappings is
`DhanInstrumentMappingSyncService.sync()`, which downloads **Dhan's live scrip master**
(`instrumentProvider.downloadInstrumentsStream()`, backed by `DhanInstrumentProvider` hitting
`properties.provider().dhan().instrumentsUrl()`) and registers only the rows present in that
single live snapshot. There is no second code path, scheduled job, or historical-scrip-master
archive anywhere in the repository that captures or retains scrip-master rows **after** a
contract's row is removed from Dhan's live file at expiry.

**INFERENCE** (combining the above `SOURCE` fact with the general, well-documented behavior of
exchange/broker instrument masters, that expired derivative rows are dropped from the live
master once the contract stops trading — the same behavior Kite's own documentation states
explicitly for its own master, §2.1 below): once an option contract expires and is removed from
Dhan's live scrip master, **this repository has no way to resolve a `securityId` for it**, because
its only ingestion path is a point-in-time snapshot of the *current* live master, never retained
historically. This is consistent with, and the root cause behind,
`DhanInstrumentMappingResolver.resolve()` (`SOURCE`, read in full) throwing
`"Dhan mapping_missing: no configured provider mapping for canonical instrument"` for any token
not present in the currently-synced mapping table — which is exactly the state an expired-but-
unarchived contract would be in.

**SOURCE** (`src/main/java/com/marketdata/historical/dhan/DhanHistoricalClient.java`, cross-
checked in Phase 2's prior investigation, `docs/DHAN_HISTORICAL_API_COVERAGE.md` §2): even setting
the resolvability question aside, this repo's own `DhanHistoricalClient.fetchCandles()` contains
an **explicit, additional, repo-side guard** that unconditionally throws
`HistoricalClientException("Dhan historical expired-contract requests are not supported")`
whenever `mapping.identityInstrumentType()` is `CE`/`PE`/`FUT` **and**
`mapping.identityExpiry().isBefore(LocalDate.now(requestZone))` — i.e., even in the hypothetical
case where a `securityId` mapping for an expired contract somehow existed in the mapping table,
this repository's code would still refuse to call `/v2/charts/historical` with it. This is a
deliberate repo-side restriction layered on top of the instrument-master resolvability problem,
not a limitation Dhan's own documented API schema states.

### 1.3 Verdict: Dhan exact-contract expired-options history

**Conditional / Not currently obtainable, for two independent and compounding reasons:**

1. **Provider-schema level (OFFICIAL-DOC):** `/v2/charts/historical`'s documented request schema
   does not itself forbid an expired `securityId` — so if a valid expired-contract `securityId`
   could be obtained by some other means (e.g., manually archiving Dhan's scrip master daily, a
   practice outside this repo's scope), the endpoint *might* serve it. This half is
   **Unverified** — no live credentials exist in this environment to test it (see §1.4 BLOCKED
   item below), and no official Dhan documentation states one way or the other whether the
   backend actually accepts an expired `securityId` once resolved (the spec only documents the
   request/response **shape**, not server-side acceptance behavior for stale identities).
2. **This repository's level (SOURCE, both deterministic — no live call needed to confirm):** (a)
   the instrument-mapping sync path only ever captures the *live* scrip master, so no expired
   contract's `securityId` is resolvable through this repo's own tooling, and (b)
   `DhanHistoricalClient` additionally refuses any CE/PE/FUT request whose expiry has passed,
   **even before** attempting to resolve or call the endpoint. These two repo-side facts alone are
   sufficient to conclude the capability is **not deliverable today through this codebase**,
   independent of what Dhan's backend would ultimately do if called directly with a hand-obtained
   `securityId`.

**`/v2/charts/rollingoption`** (dataset #2) is Dhan's only provider-level mechanism that reaches
*near* expired-option data without requiring a resolved exact `securityId` — but as established in
`docs/DHAN_HISTORICAL_API_COVERAGE.md` §1.2/§3, it is **ATM-relative-band only** (`strike` field
is `ATM`, `ATM±3~3`, `ATM±10~10` — no absolute-strike request parameter exists in the documented
schema at all) and is **entirely unimplemented in this repository** (zero references, grep-
confirmed in Phase 2's prior pass). It does not satisfy dataset #1 even where it is reachable.

**No endpoint in the fetched Dhan OpenAPI spec returns dataset #3 (a full historical chain
snapshot).** `/v2/charts/rollingoption` returns a time series of a strike **band**, not a
cross-sectional snapshot of every strike at one timestamp.

### 1.4 BLOCKED test items (recorded for future execution with credentials)

- `BLOCKED — DHAN CREDENTIALS NOT PROVIDED`
  **Endpoint:** `POST /v2/charts/historical`
  **Scenario:** Supply a `securityId` for a NIFTY option contract that expired >30 days ago
  (obtained by manually recording its `securityId` from the live scrip master *before* its
  expiry — this itself requires a scheduled pre-expiry capture, which this repo does not do
  today), with a `fromDate`/`toDate` range inside its trading life.
  **Expected fields to inspect:** HTTP status (200 vs. 4xx), and if 200, whether `ChartsResponse`
  arrays are non-empty and non-zero-padded.
  **Validation procedure:** (1) Capture the exact `securityId` for a currently-live option
  contract today; (2) re-run the identical request after that contract's expiry date passes;
  (3) compare response array lengths/content between the two calls. A non-empty, materially
  identical response after expiry would be `LIVE-API-RESPONSE` evidence the backend tolerates
  expired `securityId`s; an empty array or 4xx would confirm the backend itself rejects them,
  independent of this repo's own guard.

---

## 2. Kite Connect (Zerodha)

### 2.1 Official documentation (OFFICIAL-DOC, fetched directly from `https://kite.trade/docs/connect/v3/historical/`)

Quoted verbatim, the single most decisive sentence in Kite's own documentation:

> "It's important to note that the exchanges flush the `instrument_token` for futures and options
> contracts for every expiry... **The instrument master API only returns instrument_tokens for
> contracts that are live. It is not possible to retrieve instrument_tokens for expired contracts
> from the API, unless you regularly download and cache them.**"

This is Kite's own documentation stating, unambiguously, that:
- `instrument_token`s are **not stable** across expiry — a new token is minted per expiry cycle.
- The instrument master (`/instruments`) **only ever lists currently-live contracts** — there is
  no provider-side archive or lookup for an expired contract's token.
- The **only** way to have an expired option's `instrument_token` available at all is if the
  caller independently downloaded and cached the master **before** that contract expired.

Kite's `continuous` parameter (also OFFICIAL-DOC, same page) is explicitly documented as:

> "works for NFO and MCX **futures contracts**... Given a live contract's `instrument_token`, the
> API will return `day` candle records for the same instrument's expired contracts."

Two critical points from this exact wording:
1. **Continuous mode is documented for futures only.** The word "options" does not appear in the
   continuous-data section at all. There is **no documented equivalent "continuous options"
   concept** — Kite draws a hard line here that this repo's own `fetchCandles(..., boolean
   continuous, ...)` parameter (seen in `KiteHistoricalClientImpl`) also reflects by simply
   forwarding whatever boolean the caller passes, with no provider-side validation that
   `continuous=true` is meaningless for an options instrument_token.
2. Even for the futures case continuous supports, it only returns **day** candles for the prior
   cycle's contract — not caller-chosen intraday intervals, and not an exact-contract-by-address
   request (the caller is not supplying the expired contract's own token; they are supplying the
   **live** contract's token and letting Kite substitute the prior cycle's data server-side).

### 2.2 Cross-check against this repository's `KiteHistoricalClientImpl` (SOURCE, read in full)

- The endpoint called is `historicalApiClientFactory.getHistoricalData(kiteConnect, fromDate,
  toDate, tokenStr, interval, continuous, fetchOpenInterest)`, where `tokenStr =
  String.valueOf(instrumentToken)` — a bare numeric instrument token, supplied directly by the
  caller. **Nothing in this method validates that the token belongs to a still-live contract**,
  nor does it reject CE/PE/FUT tokens whose expiry has passed (unlike `DhanHistoricalClient`,
  which has an explicit expired-contract guard — see §1.2 above). The Kite client will happily
  attempt the call with any numeric token the caller provides.
- **This means Kite's capability is entirely bounded by the documentation fact in §2.1, not by
  this repo's code**: if a caller has independently cached an expired option's `instrument_token`
  (from before it expired), nothing in this repo's `KiteHistoricalClientImpl` prevents querying
  `/instruments/historical/:instrument_token/:interval` with it — **this repo itself places no
  additional restriction** the way the Dhan client does. The limiting factor is purely whether the
  token is obtainable in the first place, which per §2.1 requires the caller to have proactively
  cached it before expiry.
- This repo's own instrument-master code
  (`src/main/java/com/marketdata/instrument/*` — grep-confirmed: no `kite` instrument-master
  historical-archival service exists comparable to `DhanInstrumentMappingSyncService`'s live-only
  sync) does **not** implement any pre-expiry caching/archival job for Kite's instrument master
  either. So in practice, today, this repo has the same structural gap as Dhan: no expired-
  contract token is retained anywhere once Kite's live instrument list rotates it out.

### 2.3 Verdict: Kite exact-contract expired-options history

**Conditional.** Per Kite's own official documentation (§2.1), exact-contract historical queries
for an **already-expired option** are technically possible **only if the caller independently
captured and cached that contract's `instrument_token` before it expired** — Kite's documented
API itself states this is the only route, and implies the historical-candle endpoint does accept
such a cached token once held (the endpoint's own schema has no "must be currently live" field-
level restriction documented; the restriction is purely about **discoverability** of the token,
not the endpoint's willingness to serve data for an old one). This repository currently does
**not** implement any such pre-expiry token-caching/archival job, so **in this codebase as it
stands today, exact-contract expired-options history is not deliverable for Kite either**, for
the same structural reason as Dhan (§1) — an un-addressable identity — even though Kite's
documented API is comparatively more permissive in principle than Dhan's resolvable-securityId
story once a token is in hand.

Kite documents **no** equivalent to Dhan's `/v2/charts/rollingoption` (dataset #2, ATM-relative
rolling) and **no** historical option-chain-snapshot endpoint (dataset #3) anywhere in the fetched
`https://kite.trade/docs/connect/v3/` documentation tree. Kite's `continuous` flag (§2.1) is the
closest analog to dataset #2's "near-expiry rolling" concept, but it is restricted to **futures**
only, is day-candle-only, and substitutes the live contract's token for the historical request
rather than requiring (or supporting) an exact absolute-strike selector — so neither #2 nor #3 is
satisfied by Kite's documented API for options.

### 2.4 BLOCKED test items

- `BLOCKED — KITE CREDENTIALS NOT PROVIDED`
  **Endpoint:** `GET /instruments/historical/:instrument_token/:interval`
  **Scenario:** Capture a live NIFTY weekly option's `instrument_token` from `/instruments` today,
  wait for that contract to expire, then re-query the historical endpoint with the same token and
  a `from`/`to` range covering its trading life.
  **Expected fields:** HTTP status, and if 200, whether the `candles` array is populated and
  matches the same contract's intraday-period data captured live before expiry.
  **Validation procedure:** Compare pre-expiry live-queried candles against post-expiry
  historical-queried candles for the identical token/date range; any discrepancy or empty/404
  response would be `LIVE-API-RESPONSE` evidence narrowing the Conditional verdict above to a
  firm Yes/No.

---

## 3. Angel One SmartAPI

### 3.1 Documentation accessibility note

`https://smartapi.angelbroking.com/docs/Historical` and `https://smartapi.angelbroking.com/docs`
are both client-side-rendered single-page applications in this environment — the raw HTML
response contains only a React mount point (`<div id="root"></div>`) and no document content is
server-rendered or reachable via plain HTTP fetch here. **No prose documentation page content
could be retrieved.** As a substitute **official** source (same publisher, `angel-one` GitHub
organization, distributed as the company's own official Python SDK — this is being treated as
OFFICIAL-DOC by provenance, not as a third-party reproduction), this investigation fetched:

- `https://raw.githubusercontent.com/angel-one/smartapi-python/master/README.md`
- `https://raw.githubusercontent.com/angel-one/smartapi-python/master/SmartApi/smartConnect.py`

Both fetched successfully and are Angel One's own published, maintained SDK source — not a third-
party blog or scraped mirror.

### 3.2 Findings (OFFICIAL-DOC, from the fetched SDK source/README)

- The historical-candle REST route is hard-coded in `smartConnect.py`'s `_routes` map as
  `"api.candle.data": "/rest/secure/angelbroking/historical/v1/getCandleData"`, with a sibling
  `"api.oi.data": "/rest/secure/angelbroking/historical/v1/getOIData"`.
- The README's own usage example for `getCandleData` passes:
  ```python
  historicParam = {
      "exchange": "NSE",
      "symboltoken": "3045",
      "interval": "ONE_MINUTE",
      "fromdate": "2021-02-08 09:00",
      "todate": "2021-02-08 09:16"
  }
  ```
  — i.e., addressing is by **`symboltoken`** (Angel's equivalent of Kite's `instrument_token` /
  Dhan's `securityId`), resolved against Angel's own instrument/scrip master
  (`OpenAPIScripMaster.json`, the file this repo's own
  `AngelOneScripMasterParser`/`AngelOneInstrumentMappingSyncService` already parse for the **live**
  WebSocket pipeline — see §3.3).
- **No rolling/ATM-relative options endpoint** (Dhan dataset #2 analog) and **no option-chain-
  snapshot endpoint** (dataset #3) appear anywhere in the fetched `_routes` map. The only market-
  data-adjacent routes beyond candle/OI data are `api.market.data` (`/market/v1/quote` — a
  **current** quote, dataset #4 territory, not historical), `api.optionGreek`,
  `api.gainersLosers`, `api.putCallRatio`, `api.oIBuildup` — all of which are described by their
  route names as **present-state/derived analytics endpoints**, not point-in-time-in-the-past
  chain snapshot retrieval. No route name or README example suggests any of these accept a past
  date/time parameter to reconstruct a historical chain state.
- Nothing in the fetched source states or implies whether `symboltoken` values remain resolvable
  or valid for already-expired derivative contracts — this specific question is **not addressed**
  by the fetched official SDK source, and the prose documentation page describing this in words
  (if it exists) was not reachable in this environment (§3.1).

### 3.3 Cross-check against this repository (SOURCE)

Correcting a stale claim: `docs/S1_PROVIDER_CAPABILITY_MATRIX.md` (Phase prior to this one) states
*"Angel One row: confirmed via repository-wide search (`grep -i angel|smartapi`) — zero matches in
`src/main`."* **This is no longer accurate for the current repository state** — a repo-wide search
performed for this investigation finds substantial Angel One **live-feed** code:
`auth/service/AngelOneAuthService*`, `connectivity/angelone/*`, `connectivity/websocket/*AngelOne*`,
`connectivity/manager/AngelOneWebSocketConnectionManager`, `connectivity/provider/
AngelOneLiveMarketDataProvider`, `instrument/angelone/AngelOneInstrumentMappingSyncService`,
`instrument/angelone/AngelOneScripMasterParser`, `instrument/provider/AngelOneInstrumentProvider`,
plus matching test classes. This document does not re-verify or re-scope that live-feed work
(out of scope here); it is noted only because it means the capability-matrix document's "zero
Angel One code" statement is now outdated and should not be relied upon for future Angel-related
claims without re-checking.

**Specifically for historical data** (the in-scope question here): a targeted glob of
`**/historical/**/*.java` (SOURCE, run for this investigation) returns **zero** files under any
`angelone`/`angel` package — all 62 files found are Dhan-, Kite-, or provider-agnostic
(`historical/client`, `historical/backfill`, `historical/model`, etc.). **There is no
`AngelOneHistoricalClient` or equivalent anywhere in this repository.** Angel One's live-feed
instrument-mapping sync (`AngelOneInstrumentMappingSyncService`) exists for the live WebSocket
pipeline's benefit only — it has no historical-candle client consuming its mappings, mirroring
exactly how `DhanInstrumentMappingSyncService` feeds `DhanHistoricalClient` but with no Angel
analog on the historical side at all.

### 3.4 Verdict: Angel One exact-contract expired-options history

**Unverified (documentation-level), and No (this-repository-level).**

- **Documentation-level:** Angel's own SDK confirms the historical-candle endpoint is
  `symboltoken`-addressed exactly like Kite's `instrument_token`-addressed endpoint, which
  **structurally implies** the same class of problem (an expired contract's `symboltoken` must
  already be known/cached, since Angel's scrip master — like Kite's and Dhan's — is a live-
  instrument file, not a historical archive; `AngelOneScripMasterParser`/
  `AngelOneInstrumentMappingSyncService` in this repo only ever process whatever Angel's **current**
  scrip-master file contains, per `SOURCE` review of those classes' sync-on-`ApplicationReadyEvent`
  pattern, identical in shape to Dhan's §1.2). However, this specific statement ("expired
  `symboltoken`s are/are not resolvable or servable") is **not explicitly confirmed by any fetched
  official Angel One text** — the prose documentation page that might state this explicitly (the
  SPA at `smartapi.angelbroking.com/docs/Historical`) was not reachable in this environment. This
  half of the verdict is therefore `Unverified`, not `No` — it would need either a reachable
  official prose doc or a live API test (both currently blocked) to resolve conclusively.
- **This-repository-level:** **No** — there is no Angel One historical-data client of any kind in
  this codebase (§3.3). This capability does not exist here today regardless of what Angel's
  backend would ultimately permit.

No endpoint resembling dataset #2 (ATM-relative rolling) or dataset #3 (historical chain
snapshot) was found in the fetched official SDK routes for Angel One. `api.market.data` /
`api.putCallRatio` / `api.oIBuildup` are current-state-only (dataset #4), not historical, per
their README/route descriptions (no date/time-in-the-past parameter documented or present in the
fetched source).

### 3.5 BLOCKED test items

- `BLOCKED — ANGEL ONE CREDENTIALS NOT PROVIDED`
  **Endpoint:** `POST /rest/secure/angelbroking/historical/v1/getCandleData`
  **Scenario:** Capture a live NIFTY option's `symboltoken` from Angel's scrip master today, wait
  for expiry, then re-query `getCandleData` with that `symboltoken` and a date range covering its
  trading life.
  **Expected fields:** HTTP status/response `status` boolean, and if successful, whether the
  candle array is populated.
  **Validation procedure:** Identical pattern to the Kite BLOCKED item (§2.4) — compare pre- and
  post-expiry responses for the same token/date-range to determine, with a real
  `LIVE-API-RESPONSE`, whether Angel's backend tolerates an expired `symboltoken` once the caller
  already holds it.
- `BLOCKED — ANGEL ONE OFFICIAL PROSE DOCUMENTATION NOT REACHABLE IN THIS ENVIRONMENT`
  **Scenario:** Re-fetch `https://smartapi.angelbroking.com/docs/Historical` from an environment
  without the client-side-rendering restriction encountered here (e.g., a headless-browser-capable
  fetch), to read the prose text directly rather than relying on the official SDK source as a
  proxy.
  **Expected fields:** Explicit documented statement (if any) about expired-contract/`symboltoken`
  validity for historical queries, and whether any chain-snapshot or ATM-relative rolling endpoint
  exists that the SDK's `_routes` map (reverse-engineered here) might not fully capture.
  **Validation procedure:** Direct textual comparison against this document's §3.2 findings; update
  the Angel One verdict from Unverified to Yes/No/Conditional once resolved.

---

## 4. Summary table

| Provider | (1) Exact-contract expired-option history | (2) ATM-relative rolling expired-options | (3) Historical chain snapshot | (4) Current chain snapshot only |
|---|---|---|---|---|
| **Dhan** | **Conditional / Not deliverable today** — provider schema (`/v2/charts/historical`) does not itself forbid an expired `securityId` (OFFICIAL-DOC), but this repo's instrument-mapping sync only ever captures the *live* scrip master (SOURCE) so no expired `securityId` is resolvable here, **and** `DhanHistoricalClient` additionally hard-rejects any CE/PE/FUT request whose expiry has passed (SOURCE) | **NOT_SUPPORTED** — `/v2/charts/rollingoption` is documented (OFFICIAL-DOC) but entirely unimplemented in this repo (SOURCE, zero grep matches); even if implemented, its `strike` parameter is ATM-band-only, never an absolute strike (OFFICIAL-DOC) | **NOT_SUPPORTED** — no endpoint in the fetched spec returns a full-chain point-in-time snapshot (OFFICIAL-DOC) | N/A — no current-chain-snapshot endpoint found either; out of scope for this provider's documented Data APIs |
| **Kite Connect** | **Conditional** — Kite's own docs (OFFICIAL-DOC) state expired-contract `instrument_token`s are retrievable **only if the caller cached them before expiry**; this repo's client applies no additional restriction (SOURCE) but also implements no such pre-expiry caching job, so **not deliverable in this codebase today** | Partial futures-only analog (`continuous`, OFFICIAL-DOC) — explicitly **not documented for options**, day-candle-only, and substitutes the live token rather than an absolute-strike selector | **NOT_SUPPORTED** — no such endpoint found anywhere in the fetched Kite Connect v3 docs tree | N/A — not found in the fetched historical-API docs; would be a separate "market quotes" capability, out of scope here |
| **Angel One SmartAPI** | **Unverified (docs) / No (this repo)** — official SDK (OFFICIAL-DOC-by-provenance) confirms `symboltoken`-addressed historical candles, structurally analogous to Kite/Dhan's live-instrument-master problem, but the explicit prose statement about expired-token behavior could not be fetched (SPA, inaccessible here); **this repository has zero Angel One historical client code of any kind** (SOURCE, confirmed via targeted glob) | **NOT_SUPPORTED** — no such route found in the fetched official SDK `_routes` map | **NOT_SUPPORTED** — no such route found | `api.market.data`/`api.putCallRatio`/`api.oIBuildup` are current-state-only per the fetched SDK routes (OFFICIAL-DOC) — correctly **not** historical, and must not be miscounted as such |

---

## 5. One-line verdict per provider — "exact-contract expired-options history: supported?"

- **Dhan:** **Conditional / Not deliverable today** — provider schema doesn't explicitly forbid it, but this repo's live-only instrument-master sync plus an explicit code-level expired-contract guard both block it regardless.
- **Kite Connect:** **Conditional** — documented as possible only with a self-cached pre-expiry `instrument_token`, which this repo does not implement, so not deliverable in this codebase today.
- **Angel One SmartAPI:** **Unverified (official prose docs unreachable) / No (zero historical client code exists in this repository)**.
