# Dhan Endpoint Validation Report (Phase 2)

**Scope:** Documentation-only, read-only investigation. No application source code, configuration,
schema, or dependencies were modified while producing this report.

**Date of this investigation:** 2026-11-21

**Classification scheme used throughout** (per task instruction, six labels):
`SOURCE`, `OFFICIAL-DOC`, `LIVE-API-RESPONSE`, `TEST-RESULT`, `ASSUMPTION`, `INFERENCE`.
Because no Dhan credentials are available in this environment, **`LIVE-API-RESPONSE` does not
appear anywhere below except as the literal phrase "not available."** Every endpoint's overall
validation status is `DOCUMENTED_NOT_LIVE_VERIFIED` (schema/behavior known from the published
spec; never exercised against the live, authenticated API in this investigation).

---

## 0. Baseline carried forward from Phase 1 (not re-derived)

This report builds on, and does not repeat, the full investigation already recorded in
`docs/DHAN_HISTORICAL_API_COVERAGE.md` ("Phase 1"), which fetched and fully parsed
`https://api.dhan.co/v2/v3/api-docs` and cross-checked it against
`src/main/java/com/marketdata/historical/dhan/DhanHistoricalClient.java`. Phase 1's conclusions on
`/v2/charts/rollingoption` (ATM-relative-only strike selection, no absolute-strike parameter, ARM
request/response schema, ce/pe split) are reused verbatim here and only extended where this task's
checklist asks for something Phase 1 did not already cover.

`docs/S1_PROVIDER_CAPABILITY_MATRIX.md` and `docs/HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` were
re-read in full/in relevant part for this report; their existing classifications (e.g. Dhan
historical REST = "IMPLEMENTED (deactivated by operator policy)"; per-contract option OI =
`VERIFIED`; chain-wide PCR/GEX aggregation = out of Service 1's scope) are treated as
authoritative prior findings and are referenced, not re-litigated.

---

## 1. Source note — what was fetched, what succeeded/failed (SOURCE)

| URL attempted | Result |
|---|---|
| `https://api.dhan.co/v2/v3/api-docs` | **Succeeded** (re-fetched live for this report, 2026-11-21; raw JSON downloaded to a local scratch file and parsed in full with Python/`json` to enumerate every path and schema — not partially read). |
| `https://dhanhq.co/docs/v2/` | **Failed** — `WebFetchBlockedUrlError: URL resolves to blocked address 64:ff9b::fcf:8e25. URLs must not target loopback, private, or link-local addresses.` This is the same host Phase 1 reported as unreachable ("DNS/network restriction on that specific host"); this report independently re-confirms the failure with a different, more specific error (a NAT64/blocked-address rejection rather than a bare DNS failure), on the same date. |

All facts in this report that are attributed to "the spec" come from the second fetch above,
parsed with a Python script that printed every path and every named schema in
`components.schemas` — not from memory of Phase 1's report.

---

## 2. Full path inventory of the live spec (OFFICIAL-DOC)

The complete, current path list returned by `https://api.dhan.co/v2/v3/api-docs` is:

```
/alerts/multi/orders, /alerts/orders, /alerts/orders/{alertId}, /charts/historical,
/charts/intraday, /charts/rollingoption, /data/companyinfo, /data/marketmovers,
/data/newsheadline, /data/technical, /edis/bulkform, /edis/form, /edis/inquire/{isin},
/edis/tpin, /forever/orders, /forever/orders/{order-id}, /fundlimit,
/globalstocks/fundlimit, /globalstocks/holdings, /globalstocks/margincalculator,
/globalstocks/marketstatus, /globalstocks/orders, /globalstocks/orders/{order-id},
/globalstocks/trades, /globalstocks/trades/{security-id}, /globalstocks/transEstimate,
/holdings, /ip/getIP, /ip/modifyIP, /ip/setIP, /killswitch, /ledger, /margincalculator,
/margincalculator/multi, /orders, /orders/external/{correlation-id}, /orders/slicing,
/orders/{order-id}, /pnlExit, /positions, /positions/convert, /super/orders,
/super/orders/{order-id}, /super/orders/{order-id}/{order-leg}, /trades,
/trades/{from-date}/{to-date}/{page-number}, /trades/{order-id}
```

(Note: these paths are relative to the spec's declared server URL
`https://api.dhan.co/v2`, so the full path for e.g. `/charts/historical` is
`https://api.dhan.co/v2/charts/historical`, matching what the task and Phase 1 call
`/v2/charts/historical`.)

Full tag inventory across every operation in the spec: `Conditional and Multi Order`, `Data
API's`, `EDIS`, `Forever Order`, `Funds & Margin`, `Global Stocks`, `IP Setup`, `Orders`,
`Positions & Portfolio`, `Statements`, `Super Order`, `Trader's Control`. There is **no** tag
resembling "Market Data", "Instruments", "Option Chain", or "Market Depth".

**Key finding (OFFICIAL-DOC, directly observable from the above):** the live spec contains
**exactly three** market-data/chart endpoints — `/charts/historical`, `/charts/intraday`,
`/charts/rollingoption` — all under the single tag `Data API's`, plus four unrelated
point-in-time informational endpoints (`/data/technical`, `/data/marketmovers`,
`/data/companyinfo`, `/data/newsheadline`, inspected individually below in §7). **There is no
option-chain endpoint, no market-depth endpoint, and no instrument/security-master endpoint
anywhere in this OpenAPI document.** This is stated as a positive finding, not an omission on
this report's part — see §3–§5 for the implications for this task's specific questions.

---

## 3. `POST /v2/charts/historical` (daily candles)

| Attribute | Value | Classification |
|---|---|---|
| HTTP method / path | `POST /v2/charts/historical` | OFFICIAL-DOC |
| Summary (verbatim) | "fetch OHLC for daily candle" | OFFICIAL-DOC |
| Description (verbatim) | "Retrieve OHLC & Volume of daily candle for desired instrument. The data for any scrip is available back upto the date of its inception." | OFFICIAL-DOC |
| Auth requirement | Header `access-token` (string), `required: true`. No OAuth/refresh flow described anywhere in the spec for this or any Data API operation. | OFFICIAL-DOC |
| Required headers | `access-token` only (no `Content-Type` constraint stated beyond the operation's own `application/json` request body). | OFFICIAL-DOC |

**Request fields — `HistoricalChartsRequest`** (full table, all properties the schema defines; the
spec marks no field `required` at the JSON-Schema level — there is no `"required": [...]` array on
this schema object, so "required vs optional" below is an `INFERENCE` from field semantics /
Phase 1's working client, not a spec-declared constraint):

| Field | Type | Enum / format | Description (verbatim) | Required? |
|---|---|---|---|---|
| `securityId` | string | — | "Exchange standard identification for each scrip" | INFERENCE: required (no default; client cannot identify instrument without it) |
| `exchangeSegment` | string | `NSE_EQ, NSE_FNO, BSE_EQ, BSE_FNO, MCX_COMM, IDX_I` | Table of exchange/segment mappings | INFERENCE: required |
| `instrument` | string | `INDEX, FUTIDX, OPTIDX, EQUITY, FUTSTK, OPTSTK, FUTCOM, OPTFUT` | "refer charts annexure for possible values" | INFERENCE: required |
| `expiryCode` | integer (int32) | **no enum constraint published on this operation** (unlike `rollingoption`'s `[1,2,3]`) | "Represents the expiry code value, refer charts annexure for possible values." | INFERENCE: optional (not applicable to non-derivative instruments) |
| `oi` | boolean | default `false` | "Open Interest Data" | Optional (has a `default`) |
| `fromDate` | string | `format: date` (`YYYY-MM-DD`) | "Chart data request start date in format YYYY-MM-DD" | INFERENCE: required |
| `toDate` | string | `format: date` (`YYYY-MM-DD`) | "Chart data request end date in format YYYY-MM-DD" | INFERENCE: required |

- Supported exchange segments: `NSE_EQ, NSE_FNO, BSE_EQ, BSE_FNO, MCX_COMM, IDX_I` (OFFICIAL-DOC).
- Supported instrument types: `INDEX, FUTIDX, OPTIDX, EQUITY, FUTSTK, OPTSTK, FUTCOM, OPTFUT`
  (OFFICIAL-DOC).
- Supported intervals: **daily only** — this endpoint has no `interval` field at all; granularity
  is fixed at one candle per day (OFFICIAL-DOC, by absence of the field).
- Maximum request date range: **not stated** anywhere in the fetched spec text for this
  operation — UNVERIFIED (no `maxLength`, no range constraint, no prose limit found).
- Historical retention advertised: "available back upto the date of its inception" (verbatim,
  OFFICIAL-DOC) — i.e., Dhan's own description claims full inception-to-date daily history, with
  no numeric day/year cap stated.
- Pagination/chunking mechanism: **none documented** — no `page`/`cursor`/`offset` parameter
  exists on this operation (OFFICIAL-DOC, by absence).
- Rate limits: **not published** anywhere in the fetched spec (no `x-rate-limit` vendor extension,
  no prose limit found in the description or any parameter) — UNVERIFIED, consistent with Phase 1
  §2's identical finding.

**Response schema — `ChartsResponse`** (shared with `/v2/charts/intraday`, full field table):

| Field | Type | Description (verbatim) |
|---|---|---|
| `open` | number[] (double) | "Array of values representing OHLC open value" |
| `high` | number[] (double) | "Array of values representing OHLC high value" |
| `low` | number[] (double) | "Array of values representing OHLC low value" |
| `close` | number[] (double) | "Array of values representing OHLC close value" |
| `volume` | number[] (double) | "Array of values representing volume" |
| `timestamp` | number[] (double) | "Array of values representing date times in seconds since January 01, 1980" |
| `open_interest` | number[] (double) | "Array of values representing open interest" (present only when `oi:true` was requested — not stated explicitly as conditional in the schema itself, but consistent with the request's `oi` flag and with `DhanHistoricalClient`'s own handling) |

- Timestamp format / epoch origin: **"date times in seconds since January 01, 1980"** (verbatim).
  This is the 1980 epoch, not Unix's 1970 epoch — an unusual convention, explicitly stated in the
  spec text, not inferred. No timezone is stated (neither "UTC" nor "IST" appears in this
  description) — UNVERIFIED whether the 1980-epoch seconds are a UTC-based count or something
  else; this report does not guess.
- Missing fields relative to `docs/HISTORICAL_DATA_REQUIREMENTS_MATRIX.md`: no bid/ask, no
  trade-count, no VWAP/average-price field, no upper/lower circuit limit, no previous-close/
  previous-OI field anywhere in `ChartsResponse` — consistent with that matrix's own
  independently-reached conclusions for those same fields against Kite (§16 of that matrix).
- Known restrictions found in the spec text: none beyond what is stated above — no explicit
  restriction language ("cannot be used for X") appears in this operation's description.
- Validation status: **DOCUMENTED_NOT_LIVE_VERIFIED.**

### 3.1 Question 1 — is `toDate` inclusive or exclusive for `/v2/charts/historical`? (UNVERIFIED)

The spec's only text for `toDate` on this operation is: *"Chart data request end date in format
YYYY-MM-DD"* (verbatim). **No inclusivity/exclusivity wording appears anywhere in the fetched
spec for this field.** This report states explicitly, per the task's instruction not to guess:
**UNVERIFIED — the OpenAPI spec does not document whether `toDate` is inclusive or exclusive for
this endpoint.** (For comparison/transparency only, not as evidence about Dhan's actual behavior:
`DhanHistoricalClient.fetchDaily()` in this repository sends `toDate` as a plain calendar date
with no adjustment, and the repo's internal candle-range filter in `mapResponse()` treats the
*caller's* `[from, to)` window as half-open — `!start.isBefore(from) && start.isBefore(to)` — but
that is this repo's own internal filtering logic applied to whatever Dhan returns, and is not
itself evidence of what Dhan's server does with the `toDate` request parameter boundary.)

---

## 4. `POST /v2/charts/intraday` (minute candles)

| Attribute | Value | Classification |
|---|---|---|
| HTTP method / path | `POST /v2/charts/intraday` | OFFICIAL-DOC |
| Summary (verbatim) | "fetch OHLC for minute timeframe" | OFFICIAL-DOC |
| Description (verbatim) | "Retrieve OHLC & Volume of minute candle for desired instrument for current day. This data available for all segments including futures & options." | OFFICIAL-DOC |
| Auth requirement | Header `access-token` (string), `required: true` — identical to §3. | OFFICIAL-DOC |

**Request fields — `IntradayChartsRequest`:**

| Field | Type | Enum / format | Description (verbatim) |
|---|---|---|---|
| `securityId` | string | — | "Exchange standard identification for each scrip" |
| `exchangeSegment` | string | same 6-value enum as §3 | same exchange/segment table |
| `instrument` | string | same 8-value enum as §3 | same |
| `interval` | string | `"1", "5", "15", "25", "60"` | "Represents time interval in minute, refer charts annexure for possible values." |
| `oi` | boolean | default `false` | "Open Interest Data" |
| `fromDate` | string | **plain string, described only as** `"date format : yyyy-MM-dd"` (no formal `format: date` constraint, unlike the daily endpoint's `fromDate`) | same wording |
| `toDate` | string | same as `fromDate` — plain string, `"date format : yyyy-MM-dd"` | same wording |

- Supported exchange segments / instrument types: identical enums to §3.
- Supported intervals: `1, 5, 15, 25, 60` minutes (OFFICIAL-DOC). The description additionally
  states this data is "available for all segments including futures & options" (verbatim) — an
  explicit statement that F&O intraday history is supported, unlike the ambiguity around expired
  contracts discussed in §6.
- **Maximum request date range / the "90-day intraday window":** searched the entire fetched spec
  text (both this operation's `description`/`summary` and every field description on
  `IntradayChartsRequest`) for any mention of a 90-day, "three month," or other numeric window —
  **none was found.** There is no sentence anywhere in the live
  `https://api.dhan.co/v2/v3/api-docs` response resembling a 90-day limit. **Exact wording from
  the spec on this point: none exists to quote.** The 90-day figure that appears in this
  repository (`DhanHistoricalClient.MAX_INTRADAY_REQUEST = Duration.ofDays(90)`) is, per Phase
  1's own §2 table (reused here, not re-derived): *"not documented as a Dhan-imposed limit in the
  fetched spec; this is a repo-side defensive chunking choice."* This report independently
  confirms that same absence on a fresh fetch: **UNVERIFIED that Dhan enforces any 90-day (or
  other) intraday window; the 90-day constant found in this codebase is a repository-side
  engineering choice, not a cited Dhan requirement.**
- Historical retention advertised: the description says "for current day" (verbatim) — i.e., per
  Dhan's own wording, this endpoint's scope is explicitly the *current trading day only*, in
  contrast to the daily endpoint's "available back upto the date of its inception." Whether
  multi-day historical intraday requests (as this repo's chunking logic implies it supports, via
  `fromDate`/`toDate` spanning more than one day) are honored by Dhan's backend beyond "current
  day" is **UNVERIFIED** from this spec text alone — the description's plain reading suggests
  intraday data may be scoped to the current day, which would be a materially different retention
  policy than what `DhanHistoricalClient`'s 90-day chunking implementation assumes. This is flagged
  as a **CONDITIONAL** risk requiring live validation once credentials exist (see §9, Test 2).
- Pagination/chunking mechanism: none documented (same as §3).
- Rate limits: not published (same as §3).

**Response schema:** identical `ChartsResponse` shared with §3 — see that table for the full
field list, including the same "seconds since January 01, 1980" timestamp convention.

### 4.1 Question 1 (continued) — `toDate` inclusive/exclusive for `/v2/charts/intraday`? (UNVERIFIED)

Same conclusion as §3.1: the spec's only text for `toDate` here is `"date format : yyyy-MM-dd"`
(verbatim) — no inclusive/exclusive statement. **UNVERIFIED.**

---

## 5. `POST /v2/charts/rollingoption` (expired-option rolling chart)

This endpoint was already fully documented in Phase 1 (`docs/DHAN_HISTORICAL_API_COVERAGE.md`
§1.1–§1.3); the request/response schema tables there are reused verbatim and re-confirmed
unchanged on this fresh fetch (field-for-field identical: `exchangeSegment`, `interval`,
`securityId`, `instrument`, `expiryFlag`, `expiryCode` enum `[1,2,3]`, `strike` default `"ATM"`
with documented values `ATM`, `ATM±3~3`, `ATM±10~10`, `drvOptionType`, `requiredData`, `fromDate`,
`toDate`; response `OptionChartResponse → ChartData{ce,pe} → OptionChartPayload` with
`iv/oi/strike/spot/open/high/low/close/volume/timestamp` arrays, timestamp described as "List of
timestamps in unix"). This report does not repeat that full table; see Phase 1 for it. New
confirmations/extensions specific to this task below.

- HTTP method / path: `POST /v2/charts/rollingoption` (OFFICIAL-DOC).
- Summary (verbatim): "fetch expired option data".
- Description (verbatim, **note this is a slightly fuller sentence than Phase 1's report quoted**):
  *"Fetch minute-wise rolling option chart data of expired contracts - including OHLC, volume, IV
  based on strike."* This explicitly confirms the endpoint is **minute-wise** (i.e., intraday
  granularity, not daily) and is scoped specifically to **expired** contracts — both facts
  directly relevant to Question 3 below.
- Auth requirement: `access-token` header, same as §3/§4.
- Timestamp convention: **"List of timestamps in unix"** (verbatim) — confirmed still different
  wording from the 1980-epoch convention used by `/charts/historical` and `/charts/intraday` (see
  §6 for the direct three-way comparison).
- Maximum request date range / retention: not stated numerically in the spec; "expired contracts"
  is the only retention/scope qualifier given.
- Pagination/rate limits: not documented, same absence as §3/§4.
- Validation status: **DOCUMENTED_NOT_LIVE_VERIFIED** (Phase 1's classification, unchanged).

---

## 6. Instrument/security-master, option-chain, and market-depth endpoints — **do not exist in this spec**

This is a direct, explicit finding for three of this task's named endpoints, confirmed by
exhaustively enumerating every path (§2) and searching the full raw spec text (not just path
names) for the substrings `depth`, `option` (beyond `rollingoption`), `instrument` (beyond the
`instrument` *field* that appears inside chart request schemas), `scrip`, `chain`, and
`websocket`/`ws.dhan`/`wss://`:

| Named endpoint (per task) | Found in live spec? | Classification |
|---|---|---|
| Instrument/security-master endpoint | **No.** No path resembling `/instrument`, `/security`, `/scrip-master`, `/master` exists anywhere in the 46-path inventory in §2. | OFFICIAL-DOC (confirmed absent by exhaustive enumeration) |
| Option-chain endpoint (current snapshot or historical) | **No.** The only option-related path is `/charts/rollingoption` (§5), which is a time-series chart for *expired* contracts, not a chain snapshot. No path or schema named anything like `OptionChain`/`Chain`/`chainsnapshot` exists. | OFFICIAL-DOC (confirmed absent) |
| Market-depth endpoint (REST, historical or snapshot) | **No.** No path or schema containing `depth`, `bid`, `ask`, `Level2`, `Level3`, or `MarketDepth` exists anywhere in the spec. | OFFICIAL-DOC (confirmed absent) |
| WebSocket feed description referenced anywhere in the spec's text | **No.** A case-insensitive text search of the raw spec for `websocket`, `ws.dhan`, and `wss://` returned zero matches. | OFFICIAL-DOC (confirmed absent) |

**Cross-check against this repository (SOURCE, file/class/method citations):**

- `src/main/java/com/marketdata/instrument/dhan/DhanScripMasterParser.java` line 27 (Javadoc):
  *"Parses Dhan's scrip master CSV (`https://images.dhan.co/api-data/api-scrip-master.csv`)"* —
  confirming that the "instrument master" capability this repository actually uses for Dhan is a
  **public, unauthenticated, static CSV file hosted on a separate CDN host
  (`images.dhan.co`)**, not an operation inside `https://api.dhan.co/v2/...` and therefore
  structurally outside the scope of the OpenAPI spec investigated here (which only documents the
  authenticated `api.dhan.co/v2` REST surface). This is why the instrument-master "endpoint"
  cannot be found in the spec — it is not implemented by Dhan as an OpenAPI-documented REST
  operation at all, it is a CSV download.
- `src/main/java/com/marketdata/instrument/dhan/DhanInstrumentMappingSyncService.java` line 58
  constructs `new DhanInstrumentProvider(properties.provider().dhan().instrumentsUrl(), httpClient)`
  — i.e., the CSV URL is itself externally configurable (`instrumentsUrl()`), not hard-coded to
  `api.dhan.co`, reinforcing that this repo already treats it as a separate artifact from the
  Data API's historical/intraday/rollingoption endpoints.
- Live WebSocket market data: `docs/S1_PROVIDER_CAPABILITY_MATRIX.md` already records Dhan's live
  WebSocket market data as **NOT IMPLEMENTED** in this repository (`DhanLiveMarketDataProvider`,
  `DhanWebSocketConnectionManager`, `JavaNetDhanWebSocketClient`, `DhanWebSocketFrameListener`
  classes exist under `src/main/java/com/marketdata/connectivity/` but — per that same matrix
  document's "What this matrix explicitly does NOT claim" section — their packet-decoding has
  never been verified against a live production feed, and Dhan's own WebSocket protocol document
  is a separate artifact (also not reachable from this environment — same `dhanhq.co` host
  restriction as §1) from the REST OpenAPI spec investigated here. This report adds no new
  information on the WebSocket protocol itself beyond confirming it is **not described inside the
  OpenAPI JSON document** at all (unsurprising, since WebSocket connection handshakes are
  conventionally documented as prose, not OpenAPI REST paths).

---

## 7. The four `/data/*` endpoints (checked for completeness, none is market-depth/option-chain)

| Path | Summary (verbatim) | Description (verbatim) | Relevant to this task? |
|---|---|---|---|
| `/data/technical` | "technical data" | "Fetch technical indicator values for an instrument. Pass the indicators you need - only those are computed and returned. All values are point-in-time as of the latest closed candle for the requested timeframe." | No — indicator computation, not raw OHLC/depth/chain. Point-in-time only (explicitly stated), not a historical series endpoint. |
| `/data/marketmovers` | "market movers" | "Fetch top options, futures, and stocks ranked by open interest, traded volume, or price movement. Select the instrument type(s) and ranking category to retrieve the highest-ranked instruments." | No — a current/live ranked-list endpoint, not historical and not a full chain or depth feed. |
| `/data/companyinfo` | "company info" | "Fetch key company information for a single equity instrument, including company overview, valuation and profitability ratios, industry benchmarks, shareholding pattern, and key price and financial indicators." | No — fundamental/reference data, unrelated to price history, chain, or depth. |
| `/data/newsheadline` | "live news headline" | "Fetch the latest news headlines as of now, filterable by category and stock, capped at limit (max 50) items." | No — news, not market data. |

None of these four is implemented anywhere in this repository (none of `technical`,
`marketmovers`, `companyinfo`, `newsheadline` appears in any `grep -r` of
`src/main/java/com/marketdata` for this report — confirmed by the same path/tag enumeration used
in §2, cross-referenced against the file list obtained during the `src/main/java` survey in §0).

---

## 8. Direct answers to the six numbered questions in the task

1. **Is `toDate` inclusive or exclusive for `/v2/charts/historical` and `/v2/charts/intraday`?**
   **UNVERIFIED for both.** Neither operation's `toDate` field description contains any
   inclusive/exclusive wording in the live spec (verbatim texts quoted in §3 and §4). This report
   does not guess; it is recorded as an open question requiring a live authenticated test (see
   §9, Test 1).

2. **The documented 90-day intraday request window — exact wording from the spec.**
   **There is no such wording in the spec.** A full-text search of the fetched
   `https://api.dhan.co/v2/v3/api-docs` response found zero mentions of "90," "90 day," "three
   month," or any other explicit intraday date-range ceiling, on both this report's independent
   re-fetch and Phase 1's prior fetch (cross-checked against Phase 1's own §2 table conclusion,
   reused here). The 90-day figure is a **constant hard-coded in this repository**
   (`DhanHistoricalClient.MAX_INTRADAY_REQUEST = Duration.ofDays(90)`,
   `src/main/java/com/marketdata/historical/dhan/DhanHistoricalClient.java`), not a quotation from
   Dhan's own documentation. **UNVERIFIED that Dhan itself imposes a 90-day (or any) ceiling on
   this endpoint** — this must be tested live (§9, Test 2) before the 90-day constant can be
   described as "the Dhan-documented limit" anywhere else in this project's documentation.

3. **Is expired-options exact-strike history obtainable from ANY Dhan endpoint, and does the
   `/v2/charts/historical` expired-contract restriction still hold?**
   - Confirmed (reused from Phase 1, independently re-verified against the fresh fetch in §5):
     `/v2/charts/rollingoption`'s `strike` request field only accepts `ATM`, `ATM±3~3`, or
     `ATM±10~10` — **no field anywhere in the OpenAPI spec (on this or any other operation)
     accepts an arbitrary absolute strike price for an expired option.** This is a **provider-level
     (Dhan-documented) limitation**, confirmed again on this fresh fetch, not merely a Phase 1
     artifact.
   - `/v2/charts/historical` **can, per its own request schema, be called with any `securityId` +
     `instrument` (including `OPTIDX`/`OPTSTK`) regardless of whether the underlying contract has
     since expired** — the spec places no such restriction in its field descriptions (OFFICIAL-DOC,
     by absence of any such text). **However, this repository's own code explicitly blocks that
     call before it ever reaches Dhan**:
     `DhanHistoricalClient.fetchCandles()` (lines ~85-93,
     `src/main/java/com/marketdata/historical/dhan/DhanHistoricalClient.java`) throws
     `HistoricalClientException("Dhan historical expired-contract requests are not supported")`
     whenever `mapping.identityInstrumentType()` is `CE`, `PE`, or `FUT` **and**
     `mapping.identityExpiry().isBefore(LocalDate.now(requestZone))`. This confirms Phase 1's
     finding still holds, with the precise distinction restated clearly: **the restriction on
     expired-contract exact-strike history via `/v2/charts/historical` is a repository-side
     design decision, not a documented Dhan API restriction** — whereas the restriction on
     exact-strike selection via `/v2/charts/rollingoption` (ATM-relative bands only) **is** a
     Dhan-documented, provider-level restriction. Because the repo-side guard was never exercised
     against a live Dhan response (no credentials), this report cannot independently confirm or
     deny whether Dhan's backend would actually honor or reject such a call if the guard were
     removed — that remains **BLOCKED — DHAN CREDENTIALS NOT PROVIDED** (§9, Test 3).
   - Net conclusion: **No Dhan endpoint documented in this spec provides arbitrary-exact-strike
     expired-option history.** `/v2/charts/rollingoption` provides ATM-relative-band expired
     history (with actual strike values disclosed only in the *response*, per Phase 1 §1.3); this
     repository does not implement that endpoint at all (zero references, grep-confirmed by Phase
     1 and unchanged in this investigation — no new `rollingoption` references were introduced to
     the codebase during Phase 1 or since, consistent with this being a documentation-only task).

4. **Is the option-chain endpoint (if one exists) current-snapshot-only or does it support
   historical snapshots?**
   **No option-chain endpoint exists in this spec at all (§6)** — the question's premise does not
   apply to this OpenAPI document. The closest capability, `/v2/charts/rollingoption`, is not a
   chain-snapshot endpoint in any sense: it returns a **time series per ATM-relative strike band**
   for one underlying/expiry selection at a time (OHLC/IV/OI arrays over a date range), never "all
   strikes at one instant." So neither "current-snapshot-only" nor "supports historical snapshots"
   correctly characterizes anything in this spec — the capability itself (a point-in-time,
   all-strikes chain) is simply **NOT_SUPPORTED** by any endpoint found, consistent with Phase 1
   §3(c)'s conclusion, reused here.

5. **Does any endpoint in the spec support market depth or trade-level historical retrieval?**
   **No, confirmed explicitly, not merely assumed.** §6 reports a zero-match full-text search for
   `depth`/`bid`/`ask`/`Level2`/`Level3`/`MarketDepth`. The only `trades`-named paths in the entire
   46-path inventory (§2) are `/trades`, `/trades/{order-id}`, and
   `/trades/{from-date}/{to-date}/{page-number}`, all tagged `Orders` — these are **the
   authenticated account's own executed order fills** (verbatim description for the third:
   *"The api allows user to retrieve the trade history... all the trades generated for a
   particular order id"*), **not public market-wide trade-tick history**. This is the same
   distinction Phase 1 §3(e) already drew and is reconfirmed here on the fresh fetch.

6. **Timestamp epoch convention differences between the three chart endpoints.**
   Directly confirmed from the schemas quoted in §3/§4/§5:
   - `/v2/charts/historical` and `/v2/charts/intraday` (both via the shared `ChartsResponse`
     schema): `timestamp` described as *"Array of values representing date times in seconds since
     January 01, 1980"* — the **1980 epoch**, explicitly worded identically for both endpoints
     (confirmed by direct schema re-read in this report, not merely cross-referenced from Phase 1).
   - `/v2/charts/rollingoption` (via `OptionChartPayload`): `timestamp` described as *"List of
     timestamps in unix"* — i.e., the standard **1970 Unix epoch**, a materially different wording
     from the other two endpoints' explicit "1980" convention. Neither description states a
     timezone (UTC is not written anywhere in either phrase) — this remains an **ambiguity in the
     published spec** (reused from Phase 1's identical observation), not resolved by this report's
     fresh fetch.

---

## 9. Tests requiring live authenticated Dhan API access — all BLOCKED

**BLOCKED — DHAN CREDENTIALS NOT PROVIDED** for every test below. No credentials were invented,
and no live call was attempted or simulated. Each test specifies exactly what to run once
credentials exist.

### Test 1 — `toDate` inclusivity on `/v2/charts/historical`
- **Endpoint:** `POST https://api.dhan.co/v2/charts/historical`
- **Scenario:** Request a known liquid equity (e.g., a large-cap `EQUITY` security on `NSE_EQ`)
  with `fromDate = toDate = <a single known historical trading day, e.g. a recent past Friday>`.
- **Expected request payload (fields only, no fabricated sample values beyond the single test
  date; no official sample payload is published in the spec for this operation):**
  `{"securityId": "<known security id>", "exchangeSegment": "NSE_EQ", "instrument": "EQUITY",
  "fromDate": "<YYYY-MM-DD>", "toDate": "<same YYYY-MM-DD>", "oi": false}`
- **Expected response fields to inspect:** length of the `timestamp` array in `ChartsResponse`.
- **Validation procedure:** If the response contains exactly one candle whose decoded date
  (per the 1980-epoch-seconds convention, §3) equals the requested date, `toDate` is **inclusive**
  for a single-day request. If the response is empty, retry with `toDate` one calendar day later
  to disambiguate an inclusive-vs-exclusive boundary from an unrelated "no trading that day" cause
  (cross-check against a known trading-calendar holiday list first).

### Test 2 — Does `/v2/charts/intraday` actually enforce (or silently truncate to) a 90-day or
"current day" window?
- **Endpoint:** `POST https://api.dhan.co/v2/charts/intraday`
- **Scenario:** Request a known liquid `EQUITY` security with `interval = "1"`,
  `fromDate`/`toDate` spanning (a) the current trading day only, (b) a date range from ~30 days
  ago to today, and (c) a date range from >90 days ago to today.
- **Expected request payload:** `{"securityId": "<known security id>", "exchangeSegment":
  "NSE_EQ", "instrument": "EQUITY", "interval": "1", "fromDate": "<YYYY-MM-DD>", "toDate":
  "<YYYY-MM-DD>", "oi": false}`
- **Expected response fields to inspect:** whether the response's `open`/`timestamp` arrays cover
  the full requested range, are silently truncated to "current day only" (per the endpoint's own
  summary wording, §4), return an HTTP error for date ranges beyond some undocumented ceiling, or
  are honored in full regardless of range.
- **Validation procedure:** Compare returned candle-count and date coverage against the requested
  range for cases (a)/(b)/(c); record the actual boundary behavior observed and update
  `DhanHistoricalClient.MAX_INTRADAY_REQUEST` and this report only after this live evidence
  exists — do not treat the current 90-day constant as Dhan-documented truth until this test runs.

### Test 3 — Does Dhan's backend actually reject (or silently serve) `/v2/charts/historical`
requests for an expired CE/PE/FUT security, independent of this repo's own pre-emptive guard?
- **Endpoint:** `POST https://api.dhan.co/v2/charts/historical`
- **Scenario:** Using a raw HTTP client (bypassing `DhanHistoricalClient`'s guard entirely, e.g. a
  direct `curl`/Postman call with a valid `access-token`), request a known `OPTIDX`/`OPTSTK`/
  `FUTIDX`/`FUTSTK` `securityId` whose expiry date is confirmed to be in the past, with
  `fromDate`/`toDate` covering a period before that expiry.
- **Expected request payload:** `{"securityId": "<expired contract's security id>",
  "exchangeSegment": "NSE_FNO", "instrument": "OPTSTK", "fromDate": "<pre-expiry YYYY-MM-DD>",
  "toDate": "<pre-expiry YYYY-MM-DD>", "oi": false}`
- **Expected response fields to inspect:** HTTP status code and body — either a populated
  `ChartsResponse` (meaning Dhan's backend does serve expired-contract daily history and this
  repo's own guard in `DhanHistoricalClient.fetchCandles()` is a stricter-than-necessary,
  self-imposed restriction) or an explicit error (meaning Dhan's backend itself rejects it,
  independently corroborating this repo's existing guard).
- **Validation procedure:** Record the raw HTTP status/body; do not change
  `DhanHistoricalClient`'s guard behavior based on this report alone — this is a documentation
  task — but flag the live result to the owning team as input to a future, separately-scoped code
  change decision.

### Test 4 — Rate limits for all three chart endpoints
- **Endpoint:** all three of `POST /v2/charts/historical`, `POST /v2/charts/intraday`,
  `POST /v2/charts/rollingoption`.
- **Scenario:** Issue a rapid burst of valid requests (starting conservatively, e.g. 1 request/sec
  ramping up) and observe at what rate HTTP 429 (or any other throttling status/header) first
  appears.
- **Expected request payload:** any valid payload per §3/§4/Phase 1 §1.2.
- **Expected response fields to inspect:** HTTP status code, any `Retry-After` or rate-limit
  response header, and response body error message/code.
- **Validation procedure:** Record the empirically observed sustainable rate; compare against
  this repository's configured `marketdata.provider.dhan.max-requests-per-second` (documented in
  Phase 1 §2 and `S1_CONFIGURATION_REFERENCE.md`) and adjust configuration guidance (in a
  separate, code-touching change) only after this live evidence exists.

### Test 5 — Error response body shape
- **Endpoint:** any of the three chart endpoints, deliberately malformed (e.g. invalid
  `securityId`, `fromDate` after `toDate`, invalid `exchangeSegment` enum value).
- **Expected request payload:** same shape as §3/§4/Phase 1 §1.2 but with one deliberately invalid
  field per sub-test.
- **Expected response fields to inspect:** HTTP status code and the exact JSON error body shape
  (the fetched spec's `responses` blocks for these operations document only the `200` success
  schema — no 4xx/5xx body schema was found anywhere in the fetched spec, per Phase 1 §2's
  "Error response format" row, reconfirmed here).
- **Validation procedure:** Record the actual error body shape observed; compare against this
  repo's `DhanHttpException`/`HistoricalClientException` wrapping strategy
  (`src/main/java/com/marketdata/historical/dhan/`) to confirm whether any Dhan-specific error
  code/message fields are currently being discarded rather than surfaced.

---

## 10. Summary table — all endpoints at a glance

| Endpoint | Exists in live spec? | Implemented in this repo? | toDate semantics | Date-range cap documented by Dhan? | Timestamp epoch | Validation status |
|---|---|---|---|---|---|---|
| `POST /v2/charts/historical` | Yes | Yes (`DhanHistoricalClient.fetchDaily`) | UNVERIFIED | Not documented (none found) | Seconds since 1980-01-01 | DOCUMENTED_NOT_LIVE_VERIFIED |
| `POST /v2/charts/intraday` | Yes | Yes (`DhanHistoricalClient.fetchIntradayChunk`) | UNVERIFIED | Not documented (90-day value is repo-side only) | Seconds since 1980-01-01 | DOCUMENTED_NOT_LIVE_VERIFIED |
| `POST /v2/charts/rollingoption` | Yes | **No** (zero references in `src/main/java`/`src/test/java`) | UNVERIFIED (ATM-band strike selector, not an absolute date/strike inclusivity question in the usual sense) | Not documented | Unix (1970) | DOCUMENTED_NOT_LIVE_VERIFIED |
| Instrument/security-master endpoint | **No — not in this spec** | Yes, but via a separate, unauthenticated CSV (`images.dhan.co/api-data/api-scrip-master.csv`), not an OpenAPI-documented REST path | N/A | N/A | N/A | N/A (out of OpenAPI-spec scope entirely) |
| Option-chain endpoint | **No — does not exist** | No | N/A | N/A | N/A | N/A |
| Market-depth endpoint | **No — does not exist** | No (live WS depth decoding, where present for other brokers, is unrelated REST-vs-WebSocket territory; see §6) | N/A | N/A | N/A | N/A |
| WebSocket feed description in this spec | **No — not present anywhere in the OpenAPI document** | Partially (Dhan WebSocket classes exist in `connectivity/`, per `S1_PROVIDER_CAPABILITY_MATRIX.md`, but are NOT IMPLEMENTED/verified for live data per that same matrix) | N/A | N/A | N/A | N/A |

---

## 11. What this report does not claim

- It does not claim any figure in §9's tests has been run; every one of those five tests is
  **BLOCKED — DHAN CREDENTIALS NOT PROVIDED**, with no simulated or fabricated outcome recorded
  anywhere in this document.
- It does not claim the 1980-epoch-seconds convention has been verified by decoding an actual
  Dhan response — it is quoted directly from the OpenAPI spec's `description` text, which is an
  `OFFICIAL-DOC` classification, not a `LIVE-API-RESPONSE` one (no live response was obtained).
- It does not alter, and is not a proposal to alter, any of this repository's existing source
  code, configuration, or documentation files other than creating this new file.
- It does not claim `dhanhq.co/docs/v2/` is permanently unreachable in all environments — only
  that it was unreachable, for a stated technical reason (`WebFetchBlockedUrlError`, blocked
  address), from this specific investigation environment on this date, consistent with the
  identical finding already recorded by Phase 1.
