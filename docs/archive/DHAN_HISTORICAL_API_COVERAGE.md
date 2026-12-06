# Dhan Historical / Rolling-Option API Coverage

**Date of this investigation:** 2026-11-21

## 0. Source note on how this was obtained

`https://dhanhq.co/docs/v2/` (the human-readable prose documentation site) could not be fetched
directly from this environment (DNS/network restriction on that specific host). Instead, the
**official machine-readable OpenAPI 3.0.1 specification served directly by the Dhan production
API gateway**, at `https://api.dhan.co/v2/v3/api-docs`, was fetched and read in full (it is the
same spec that powers the dhanhq.co/docs/v2 UI — each operation's `externalDocs.url` field
points back to `https://dhanhq.co/docs/v2/` or `.../v1/`, confirming it is Dhan's own canonical,
currently-live schema, not a third-party mirror). All schema facts below are quoted or
paraphrased directly from that JSON response; **no sample payload has been fabricated** — where
the OpenAPI spec does not include an `example` for a schema, this is stated explicitly as "no
official sample payload published in this spec."

---

## 1. Endpoint: `POST /v2/charts/rollingoption` ("fetch expired option data")

### 1.1 Authentication (VERIFIED)
- Single header parameter `access-token` (string, required) on every Data API call, including
  this one. No OAuth/refresh-token flow is described anywhere in the fetched spec for this
  endpoint family — consistent with `DhanAuthService`/`ApplicationProperties` in this repo using
  a static, manually generated access token (cross-checked in Deliverable A / provider matrix:
  *"N/A (historical client uses a static access token, no login/refresh flow implemented)"*).

### 1.2 Request schema — `OptionChartRequest` (VERIFIED, quoted from the OpenAPI spec)

| Field | Type | Enum / constraint | Description (as published) |
|---|---|---|---|
| `exchangeSegment` | string | `NSE_EQ, NSE_FNO, BSE_EQ, BSE_FNO, MCX_COMM, IDX_I` | Exchange + segment table published in the spec. |
| `interval` | string | `"1", "5", "15", "25", "60"` | Time interval in minutes. **Note: `"25"` is a documented valid value; Kite-style 25-minute candles are not an interval this repository's `HistoricalInterval` enum supports at all (`MINUTE, FIVE_MINUTE, FIFTEEN_MINUTE, SIXTY_MINUTE, DAY`) — see §2.** |
| `securityId` | integer (int32) | — | "Underlying security Id." |
| `instrument` | string | `INDEX, FUTIDX, OPTIDX, EQUITY, FUTSTK, OPTSTK, FUTCOM, OPTFUT` | Instrument type enum. |
| `expiryFlag` | string | `MONTH, WEEK` | Expiry cadence selector. |
| `expiryCode` | integer (int32) | enum `1, 2, 3` | "Expiry code value" — a **relative ordinal selector** (near/next/far expiry), **not** an absolute expiry date and **not** a specific exact historical expiry identifier. |
| `strike` | string | default `"ATM"`; documented values `ATM`, `ATM±3~3` ("all instruments"), `ATM±10~10` ("only for index near expiry") | **ATM-relative strike-band selector only.** There is no field anywhere in this schema accepting an arbitrary absolute strike price (e.g., "22500") for a historical request. |
| `drvOptionType` | string | `CALL, PUT` | Option type filter. |
| `requiredData` | array of string | item enum `open, high, low, close, iv, volume, strike, oi, spot` | Caller selects which fields to receive, presumably to reduce payload size. |
| `fromDate` | string | format `date` (`YYYY-MM-DD`) | Request start date. |
| `toDate` | string | format `date` (`YYYY-MM-DD`) | Request end date. |

No official sample request JSON is published in the fetched spec for this operation (the spec
defines schema/types/enums/descriptions only, no `example` block on `OptionChartRequest`) — no
sample payload is fabricated here.

### 1.3 Response schema — `OptionChartResponse` → `ChartData` → `OptionChartPayload` (VERIFIED)

```
OptionChartResponse { data: ChartData }
ChartData { ce: OptionChartPayload, pe: OptionChartPayload }   // "Chart data for call (ce) and put (pe) options"
OptionChartPayload {
  iv:        number[]   // implied volatility
  oi:        integer[] (int64)
  strike:    number[] (double)   // <-- actual strike prices ARE returned per data point
  spot:      number[] (double)
  open/high/low/close: number[] (double)
  volume:    integer[] (int64)
  timestamp: integer[] (int64)  // documented as "timestamps in unix" for this endpoint specifically
}
```

Key facts (VERIFIED from the spec text verbatim):
- `strike` is a returned array field — the endpoint **does return the actual strike price** for
  each data point, not just an ATM-relative offset label. So while the *request* selects a
  strike **band** relative to ATM, the *response* does disclose the concrete strike values within
  that band.
- The response is split into parallel `ce`/`pe` arrays (both options types returned together, not
  request-side CE/PE single selection only — `drvOptionType` on the request appears to be an
  additional filter rather than the sole selector, since the response always has both `ce` and
  `pe` keys per the schema).
- **Timestamp format for this endpoint is "timestamps in unix"** (i.e., standard Unix epoch,
  seconds since 1970-01-01) — explicitly different wording from the sibling
  `/v2/charts/historical` / `/v2/charts/intraday` endpoints (see §1.4), where the spec instead
  describes "date times in seconds since January 01, 1980." No timezone is specified beyond
  "unix" in either case; neither description states UTC explicitly, which this document treats as
  an **ambiguity in the published spec** (CONDITIONAL — assume UTC/Unix convention but it is not
  stated as such in the fetched text).
- No official sample response JSON is published for `OptionChartResponse` in the fetched spec.

### 1.4 Sibling endpoints also inspected for cross-reference (VERIFIED)

- `POST /v2/charts/historical` (`HistoricalChartsRequest` → `ChartsResponse`): daily OHLC,
  "available back upto the date of its inception" per the spec summary. Request fields:
  `securityId` (string), `exchangeSegment` (same 6-value enum), `instrument` (8-value enum, same
  as rollingoption), `expiryCode` (int32, **no enum constraint published** on this operation,
  unlike rollingoption's `[1,2,3]`), `oi` (boolean, default false), `fromDate`/`toDate` (string,
  format `date`).
- `POST /v2/charts/intraday` (`IntradayChartsRequest` → `ChartsResponse`): minute-level OHLC
  "for current day" per the spec summary, "available for all segments including futures &
  options." Request fields are the same shape minus `expiryCode`, plus `interval` (same `"1","5",
  "15","25","60"` enum) and `fromDate`/`toDate` as plain strings described only as
  `"date format : yyyy-MM-dd"` (not a formal `format: date` constraint, unlike the daily endpoint
  — a minor published-spec inconsistency, noted but not material).
- `ChartsResponse` (shared by both of the above): `open/high/low/close/volume: number[]`,
  `timestamp: number[]` described as **"Array of values representing date times in seconds since
  January 01, 1980"**, `open_interest: number[]` (optional, present only when `oi:true` was
  requested). This 1980-epoch convention is unusual among trading APIs and is explicitly called
  out in the spec text, not inferred.

---

## 2. Cross-check against this repository's `DhanHistoricalClient` implementation

File inspected in full:
`src/main/java/com/marketdata/historical/dhan/DhanHistoricalClient.java` (and its collaborators
`DhanHistoricalHttpTransport.java`, `DhanRequestRateLimiter.java`, `DhanInstrumentMapping.java`).

| Capability | Documented in Dhan's OpenAPI spec | Implemented in this repo | Classification |
|---|---|---|---|
| `POST /v2/charts/historical` (daily) | Yes (§1.4) | **Yes** — `DAILY_ENDPOINT = "/v2/charts/historical"`, called from `fetchDaily()`. Request body built in `requestBody()`: `securityId`, `exchangeSegment`, `instrument`, `fromDate`, `toDate`, optional `oi`. | VERIFIED |
| `POST /v2/charts/intraday` | Yes (§1.4) | **Yes** — `INTRADAY_ENDPOINT = "/v2/charts/intraday"`, called from `fetchIntradayChunk()`, additionally sets numeric `interval` in the body (`dhanInterval` mapped from `HistoricalInterval`: `MINUTE→1, FIVE_MINUTE→5, FIFTEEN_MINUTE→15, SIXTY_MINUTE→60, DAY→null`). Client-side chunking caps each request to `MAX_INTRADAY_REQUEST = Duration.ofDays(90)` (not documented as a Dhan-imposed limit in the fetched spec; this is a repo-side defensive chunking choice). | VERIFIED |
| `"25"`-minute interval (documented valid Dhan value) | Yes — `interval` enum includes `"25"` | **No** — `HistoricalInterval` enum in this repo has no 25-minute member; `DhanHistoricalClient.interval()` throws `HistoricalClientException("Dhan historical interval is unsupported")` for anything outside `MINUTE/FIVE_MINUTE/FIFTEEN_MINUTE/SIXTY_MINUTE/DAY`. | **NOT_SUPPORTED** (a documented Dhan capability this repo's domain model cannot express) |
| `POST /v2/charts/rollingoption` (expired-options rolling chart) | Yes (§1.1-§1.3) | **No** — repo-wide grep for `rollingoption` across `src/main/java` and `src/test/java` returns **zero matches**. No endpoint constant, no request/response mapping, no test exists for this operation anywhere in the repository. | **NOT_SUPPORTED — confirmed absent, not merely unused** |
| Expired-contract historical requests in general (CE/PE/FUT whose expiry has passed) | Not a universal restriction in the documented `/v2/charts/historical`/`/intraday` schemas (no such guard is described in the spec text) | **Explicitly blocked by this repo's own code**: `DhanHistoricalClient.fetchCandles()` throws `HistoricalClientException("Dhan historical expired-contract requests are not supported")` whenever `mapping.identityInstrumentType()` is `CE`/`PE`/`FUT` **and** `identityExpiry().isBefore(LocalDate.now(requestZone))`. | VERIFIED (deliberate repo-side restriction, not a Dhan API restriction) |
| `timestampUnit`/`timestampEpoch` configurability (`SECOND`/`MILLI`, `UNIX_1970`/`EPOCH_1980`) | The spec documents the 1980-epoch convention for `/charts/historical`/`/intraday` only, and plain "unix" for `/charts/rollingoption` | **Implemented generically** via `ApplicationProperties.TimestampUnit`/`TimestampEpoch` and `DhanHistoricalClient.timestampUnit`/`timestampEpoch` fields, with `EPOCH_1980` mapped to `Instant.parse("1980-01-01T00:00:00Z")`. Configured per-deployment via `DHAN_TIMESTAMP_UNIT`/`DHAN_TIMESTAMP_EPOCH` env vars rather than hard-coded, which correctly anticipates the documented 1980-epoch quirk — **but the config is per-client-global, not per-endpoint**, so it would need a manual flip if a future implementation of `/charts/rollingoption` (plain Unix epoch, per §1.3) were added without extra per-endpoint epoch handling. | VERIFIED, with a caveat for future `rollingoption` support |
| Response array-length / OHLC / negative-value validation | Not specified as a client obligation in the spec (server-side response shape documented, no client validation mandated) | **Implemented** — `mapResponse()` requires all parallel arrays (`timestamp/open/high/low/close/volume[/open_interest]`) to have equal length, rejects non-numeric/negative prices, rejects out-of-order/duplicate timestamps, and routes through `HistoricalCandleRecord`'s canonical constructor for OHLC sanity. | VERIFIED |
| Rate limiting | Spec does not publish a numeric rate-limit figure for Data API's in the fetched content | **Implemented** — `DhanRequestRateLimiter` (Bucket4j token bucket + semaphore), configured via `marketdata.provider.dhan.max-requests-per-second` (default `0` in `application.yml`, i.e., must be explicitly set before Dhan historical can be used — see Deliverable A §4). | VERIFIED (repo-side limiter; not derived from a documented Dhan numeric limit in this fetch) |
| Retry / backoff on transient failure | Not specified in the fetched spec | **Implemented** — `postWithRetry()`, `MAX_RETRIES = 2`, linear backoff `100ms * (attempt+1)`, HTTP 429 mapped to a retryable `HistoricalClientException`. | VERIFIED |
| Error response format | Not captured in this fetch (the OpenAPI spec's `responses` blocks for Data API's only describe the `200` success schema, no documented 4xx/5xx body schema was found in the sections read) | Repo wraps transport failures in `DhanHttpException` (status code + retryable flag), then `HistoricalClientException`. | **UNVERIFIED against Dhan's actual error body shape** — this repo's error handling is a reasonable general HTTP-status-based strategy, not something cross-checked against a documented Dhan error-response JSON schema (none was found in the portions of the spec read). |
| Pagination / chunking guidance from Dhan itself | Not documented in the fetched spec for Data API's (no `page`/`cursor` parameters on any of the three chart endpoints) | Repo-side, self-imposed 90-day intraday chunking (`MAX_INTRADAY_REQUEST`) — a defensive choice, not a response to a documented Dhan pagination requirement. | VERIFIED repo behavior; **UNVERIFIED** that Dhan requires or even accepts exactly this window (no live credentials to test — same blocker as Deliverable A §10). |

---

## 3. Direct capability answers (six-label classification, each capability treated separately)

| # | Capability | Label | Justification |
|---|---|---|---|
| (a) | Historical **expired-options rolling data** (i.e., `/v2/charts/rollingoption` itself, OHLC/IV/strike series for an expired contract selected by relative expiry + ATM-relative strike band) | **NOT_SUPPORTED** | The endpoint exists and is documented by Dhan (§1), but is entirely unimplemented in this repository — zero references anywhere in `src/main/java`/`src/test/java` (grep-confirmed). This repo cannot serve this capability today regardless of provider activation. |
| (b) | **Arbitrary exact-strike** expired-contract history (i.e., caller supplies a specific absolute strike, e.g. 22500, for an expired contract, independent of ATM) | **NOT_SUPPORTED** | Even if `/v2/charts/rollingoption` were implemented, Dhan's own documented request schema (§1.2) only accepts a `strike` **band relative to ATM** (`ATM`, `ATM±3~3`, `ATM±10~10`) — there is no absolute-strike request parameter published anywhere in the fetched spec for this or any chart endpoint. This is a **provider-level** limitation, not merely a repo-implementation gap: Dhan's documented API does not expose this capability at all as far as this fetch shows. Separately, the repo's own `/v2/charts/historical`/`/intraday` clients (which do take an absolute `securityId`/instrument identity, not a strike band) explicitly refuse any CE/PE/FUT request whose expiry is already in the past (§2), so even the implemented endpoints cannot serve expired-contract history today. |
| (c) | **Complete historical option-chain snapshots** (all strikes, both CE and PE, for a given expiry, at a given historical point in time) | **NOT_SUPPORTED** | No endpoint in the fetched spec returns a full chain snapshot; `/v2/charts/rollingoption` returns a **time series** of IV/OHLC/strike/OI per *band-limited* strikes, not a complete point-in-time chain across all strikes. Even if implemented, it would only ever yield a partial-strike-band rolling series, not a full chain. |
| (d) | Historical **bid/ask and market depth** | **NOT_SUPPORTED** | None of the three chart endpoints read in this fetch (`/charts/historical`, `/charts/intraday`, `/charts/rollingoption`) include any bid/ask/depth-level field in their response schemas (`ChartsResponse`, `OptionChartPayload`) — only OHLC/volume/OI/IV/strike/spot. No separate "historical depth" endpoint was found among the paths read. This is independent of (and not to be conflated with) Dhan's **live** WebSocket depth capability, which `S1_PROVIDER_CAPABILITY_MATRIX.md` separately documents as implemented for live/real-time use only. |
| (e) | Historical **trade-level order flow** (individual executed trades/prints, not aggregated candles) | **NOT_SUPPORTED** | No trade-tick-level historical endpoint was found among the Data API paths read (`/data/technical`, `/data/newsheadline`, `/data/marketmovers`, `/data/companyinfo`, `/charts/rollingoption`, `/charts/intraday`, `/charts/historical`). The `/trades`/`/trades/{order-id}`/`/trades/{from-date}/{to-date}/{page-number}` endpoints that do exist in the spec are **order/trade-book endpoints for the authenticated account's own executed orders** (tags: "Orders"), not public historical market trade-flow data — a materially different capability that must not be conflated with (e). |

---

## 4. Reconciliation with operator policy ("DhanHQ must not be activated per mandate")

`docs/S1_PROVIDER_CAPABILITY_MATRIX.md` states (quoted verbatim): *"Historical REST candles |
**IMPLEMENTED** (deactivated by operator policy — DhanHQ must not be activated per mandate)"* for
DhanHQ v2.

Cross-checked against this repo's configuration (VERIFIED, `application.yml`, see Deliverable A
§4): `marketdata.provider.dhan.enabled: false` ships as the default, and
`marketdata.provider.historical-selection` defaults to `kite`. `DhanHistoricalClient` is only
instantiated at all when `marketdata.provider.historical-selection=dhan` (Spring
`@ConditionalOnProperty`), and `isEntitlementActive()` additionally requires
`properties.historical().enabled()`, `properties.provider().dhan().enabled()`, and
`properties.isDhanHistoricalConfigurationValid()` to all be true simultaneously.

**Reconciliation conclusion:**
- The code's shipped defaults are **consistent** with the stated operator mandate: Dhan historical
  is off by default and requires at least two independent configuration flags plus valid
  credentials to switch on.
- However, **this is a configuration-enforced policy, not a hard-coded compile-time or
  feature-flag kill switch that cannot be overridden by environment variables alone.** Any
  deployment pipeline, `.env` file, or operator that sets `HISTORICAL_PROVIDER=dhan`,
  `DHAN_ACCESS_TOKEN=...`, and the other required Dhan env vars (all read directly from
  environment variables with no additional approval gate in code) would activate it without
  further code changes. This is flagged as a **CONDITIONAL** risk in Deliverable A §10 — it is a
  structural observation about how the policy is enforced today, not evidence that the mandate
  has been or will be violated.
- Separately, and regardless of activation state: **this repository could not serve capability
  (a)/(b)/(c)/(d)/(e) above even if Dhan were activated**, because `/v2/charts/rollingoption` is
  unimplemented and the other implemented endpoints explicitly reject expired-contract requests.
  Any assumption in other project documents that "Dhan is production-active and serving expired-
  options history" would be factually incorrect on two independent grounds: (1) it is disabled by
  policy/default configuration, and (2) even if enabled, the code does not implement the one
  endpoint (`rollingoption`) that would be needed for that specific capability.
