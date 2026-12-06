# Historical Data Sample Validation (Phase 2, Deliverable E)

## 0. Purpose, scope, and rule

This document records **only** real sample payloads that are published
verbatim in a provider's official documentation, quoted with their source URL.
Where no credentials were available to call an endpoint live, **and** no
official sample payload is published for that dataset category, this document
writes `NO SAMPLE AVAILABLE — missing evidence, not fabricated` rather than
inventing a plausible-looking value. No OBI/TFI/microprice/order-book value is
fabricated anywhere in this document, per the Phase 2 mandate and
`HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §17's own findings (depth/trade-level
data is live-only and not backfillable — see
`HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` for the full investigation).

## 1. Real official sample payloads found

### 1.1 Kite Connect — historical candle API (array format)

Source: `kite.trade/docs/connect/v3/historical/` (fetched verbatim this
session).

Documented response structure: *"The response is an array of records, where
each record in turn is an array of the following values —
`[timestamp, open, high, low, close, volume]`."*

Full documented example response (for NSE-ACC, minute candles,
2017-12-15 09:15–09:20 IST), quoted verbatim:

```json
{
  "status": "success",
  "data": {
    "candles": [
      ["2017-12-15T09:15:00+0530", 1704.5, 1705, 1699.25, 1702.8, 2499],
      ["2017-12-15T09:16:00+0530", 1702, 1702, 1698.15, 1698.15, 1271],
      ["2017-12-15T09:17:00+0530", 1698.15, 1700.25, 1698, 1699.25, 831],
      ["2017-12-15T09:18:00+0530", 1700, 1700, 1698.3, 1699, 771],
      ["2017-12-15T09:19:00+0530", 1699, 1700, 1698.1, 1699.8, 543]
    ]
  }
}
```

Classification: `OFFICIAL-DOC`. Timestamp format: ISO-8601 with explicit
`+0530` (IST) offset — a self-describing, unambiguous timezone marker.

### 1.2 DhanHQ v2 — daily historical candle API (parallel-array format)

Source: `dhanhq.co/docs/v2/historical-data/` (fetched verbatim this session,
`POST /charts/historical`).

Documented request:
```json
{
  "securityId": "1333",
  "exchangeSegment": "NSE_EQ",
  "instrument": "EQUITY",
  "expiryCode": 0,
  "oi": false,
  "fromDate": "2022-01-08",
  "toDate": "2022-02-08"
}
```

Documented response (quoted verbatim, truncated to first 5 of the 20
published values per array for brevity — the full published sample has 20
entries per array):
```json
{
  "open": [3978, 3856, 3925, 3918, 3877.85],
  "high": [3978, 3925, 3929, 3923, 3977],
  "low": [3861, 3856, 3836.55, 3857, 3860.05],
  "close": [3879.85, 3915.9, 3859.9, 3897.9, 3968.15],
  "volume": [3937092, 1906106, 3203744, 6684507, 3348123],
  "timestamp": [1326220200, 1326306600, 1326393000, 1326479400, 1326565800],
  "open_interest": [0, 0, 0, 0, 0]
}
```

Classification: `OFFICIAL-DOC`. Timestamp format: integer epoch seconds. The
accompanying OpenAPI schema (`api.dhan.co/v2/v3/api-docs`,
`#/components/schemas/ChartsResponse`) documents the `timestamp` field as
*"Array of values representing date times in seconds since January 01, 1980"*
— **not** the standard Unix epoch (1970-01-01). This is a documented,
provider-specific epoch base and is flagged in §3 below as a required
timestamp-conversion check before any cross-provider comparison.

### 1.3 DhanHQ v2 — OpenAPI schema field definitions (no populated example)

Source: `api.dhan.co/v2/v3/api-docs` (official machine-readable OpenAPI 3.0.1
spec, fetched verbatim this session). The `HistoricalChartsRequest` and
`ChartsResponse` schemas are formally typed (field name, JSON `type`,
`format`, and a human-readable `description` per field) but — unlike the
`dhanhq.co/docs/v2/historical-data/` narrative page (§1.2) — this
machine-readable spec does **not** embed populated example values; it is
schema-only. Classification: `OFFICIAL-DOC` for the schema/types themselves.

## 2. Dataset categories with NO SAMPLE AVAILABLE

For every category below, no credentials were available to call the endpoint
live, and no official sample payload (populated with real or provider-supplied
illustrative values) could be found published in any of the documentation
pages reachable in this session.

| Dataset category | Why no sample exists | Status |
|---|---|---|
| Kite WebSocket live tick (`full`/`quote`/`ltp` mode binary packet) — decoded field values | Kite's docs describe the **byte layout** (field name, byte offset, type) but publish no populated example packet (binary protocols are not screenshot-friendly in docs, and no live connection was available to capture one) | NO SAMPLE AVAILABLE — missing evidence, not fabricated |
| Kite 5-level market depth (live) | Same reason — byte layout documented, no populated example; also `BLOCKED — KITE CREDENTIALS NOT PROVIDED` for a live capture | NO SAMPLE AVAILABLE — missing evidence, not fabricated |
| DhanHQ live Full Packet (depth/LTP/OI fields) | Byte layout documented (`dhanhq.co/docs/v2/live-market-feed/`), no populated example; `BLOCKED — DHAN CREDENTIALS NOT PROVIDED` | NO SAMPLE AVAILABLE — missing evidence, not fabricated |
| DhanHQ 20-level / 200-level Full Market Depth (live) | Byte layout documented (`dhanhq.co/docs/v2/full-market-depth/`), no populated example; `BLOCKED — DHAN CREDENTIALS NOT PROVIDED` | NO SAMPLE AVAILABLE — missing evidence, not fabricated |
| DhanHQ intraday candle API (`/charts/intraday`) populated response | Request structure documented with a real example request body, but the response section for this specific endpoint does not repeat a populated example distinct from §1.2's daily sample | NO SAMPLE AVAILABLE — missing evidence, not fabricated |
| Angel One SmartAPI historical candle API response | `smartapi.angelbroking.com/docs/Historical` is a client-rendered SPA that returned no text content to this tool (direct fetch and Wayback Machine snapshot both returned only the pre-render shell — see `HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` §4); the PyPI `smartapi-python` SDK page shows only the **request** shape (`getCandleData(historicParam)` with `exchange/symboltoken/interval/fromdate/todate`), not a populated response | `BLOCKED — ANGEL ONE CREDENTIALS NOT PROVIDED`, compounded by inaccessible docs portal. NO SAMPLE AVAILABLE — missing evidence, not fabricated |
| Angel One SmartAPI WebSocket market-data packet (any mode) | Same inaccessible-docs reason | `BLOCKED — ANGEL ONE CREDENTIALS NOT PROVIDED`. NO SAMPLE AVAILABLE — missing evidence, not fabricated |
| Any OBI/TFI/microprice/order-book-derived value, for any provider, at any point in history | These are not provided by any broker (confirmed in `HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` §5) and have never been captured by this platform's own pipeline either (same document, §6) — there is no raw material from which a genuine sample could be drawn, live or historical | NO SAMPLE AVAILABLE — missing evidence, not fabricated. **This document does not invent one.** |
| India VIX historical values (PDF §4.2 methodology) | No NSE official-methodology sample payload was located in this pass (out of scope path for this specific Deliverable E investigation; flagged for a follow-up pass rather than guessed) | NO SAMPLE AVAILABLE — missing evidence, not fabricated |

## 3. Validation procedures to apply once real data is available

These procedures are recorded for future application against genuine live or
historical API responses. **They have not been applied to any fabricated data
in this document** — there is no fabricated data here to apply them to.

### 3.1 Timestamp format verification against NSE session boundaries (09:15–15:30 IST)

1. Confirm the documented timestamp format for the provider in question before
   any arithmetic:
   - Kite historical candles: ISO-8601 string with explicit `+0530` offset
     (self-describing; no conversion ambiguity) — confirmed in §1.1.
   - Dhan historical candles: integer epoch **seconds since 1980-01-01**, per
     the official `ChartsResponse.timestamp` schema description (§1.2) — this
     is non-standard versus Unix epoch (seconds since 1970-01-01) and **must
     not** be parsed with a standard Unix-epoch deserializer without first
     verifying the 1980-vs-1970 base against a known reference row (e.g. spot
     check the sample row `1326220200` and confirm it resolves to a sane
     2012-era NSE trading timestamp under whichever base is actually used —
     this spot-check was not performed in this pass because confirming it
     correctly requires either a second independent source or a live
     correlated query, neither of which was available; flagged here as a
     concrete follow-up rather than resolved by assumption).
   - Angel One: format not confirmed in this pass (docs portal inaccessible).
2. For each candle timestamp, convert to IST (UTC+5:30) and assert it falls
   within `09:15:00 ≤ t ≤ 15:30:00` for the regular NSE equity/F&O session (per
   `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §13's cited `[NSE-1]`/`[BSE-1]`
   09:15–15:30 IST window), excluding any explicitly flagged special/Muhurat
   session dates from `special_trading_sessions` for that calendar date.
3. Reject or flag any record whose timestamp falls strictly outside that
   window (after confirming it is not a legitimately flagged special session)
   as a timestamp-provenance anomaly requiring investigation, not a validation
   failure to silently fix by reinterpreting the value.
4. Confirm interval boundaries are consistent: for `minute` candles, every
   consecutive pair of timestamps in a contiguous session should differ by
   exactly 60 seconds (Kite) with no unexplained gaps during continuous
   trading, modulo documented exchange-side gaps.

### 3.2 OHLC relationship validation rules

For every candle record, once real data is available:

1. `high ≥ open`, `high ≥ close`, `high ≥ low`
2. `low ≤ open`, `low ≤ close`, `low ≤ high`
3. `volume ≥ 0` (and `open_interest ≥ 0` where present/applicable per
   instrument type — Dhan's sample in §1.2 shows `open_interest: 0` for an
   equity instrument, consistent with OI only applying to F&O per
   `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §3/§5)
4. Spot-check rule 1–2 against the real Kite sample in §1.1 as a worked
   example (this is checking the *rule*, not fabricating data — the values
   are the provider's own published sample): row
   `["2017-12-15T09:15:00+0530", 1704.5, 1705, 1699.25, 1702.8, 2499]` →
   `open=1704.5, high=1705, low=1699.25, close=1702.8` → `1705 ≥ 1704.5` ✓,
   `1705 ≥ 1702.8` ✓, `1705 ≥ 1699.25` ✓, `1699.25 ≤ 1704.5` ✓,
   `1699.25 ≤ 1702.8` ✓, `1699.25 ≤ 1705` ✓ — all four relationships hold
   for this one real, officially-published row.
5. Any record failing rules 1–3 against genuine provider data should be
   routed to a data-quality quarantine path, not silently corrected or
   discarded without logging, consistent with the mandate's general
   data-quality posture.

## 4. What evidence exists vs. what evidence is pending credentials

| Dataset | Evidence that exists today | What is pending credentials |
|---|---|---|
| Kite historical candles (OHLCV) | Real official sample payload (§1.1), exact response schema, timestamp format | A genuine live call to confirm the published sample still matches current API behavior (format stability over time) |
| Dhan historical candles (OHLCV + OI) | Real official sample payload (§1.2), OpenAPI schema (§1.3), epoch-base caveat identified | A genuine live call; resolution of the 1980-vs-1970 epoch-base spot-check (§3.1) |
| Kite live tick / 5-level depth | Byte-layout documentation only (no populated example) | `BLOCKED — KITE CREDENTIALS NOT PROVIDED` — a live WebSocket capture is the only way to get a real packet sample |
| Dhan live tick / 5-, 20-, 200-level depth | Byte-layout documentation only (no populated example) | `BLOCKED — DHAN CREDENTIALS NOT PROVIDED` — same reasoning |
| Angel One historical candles | Request-shape only, from the official SDK's PyPI page; no populated response example found anywhere reachable | `BLOCKED — ANGEL ONE CREDENTIALS NOT PROVIDED`, **and** the primary docs portal itself was inaccessible to this tool (client-rendered SPA) — a future pass needs either credentials or a headless-browser-capable fetch to close this gap |
| Angel One live tick / depth | No documentation text reachable at all | `BLOCKED — ANGEL ONE CREDENTIALS NOT PROVIDED`, same compounding docs-portal gap |
| Any OBI/TFI/microprice/order-book-derived historical value | None — genuinely does not exist anywhere (not a credentials gap; see `HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` §5–§6) | Not "pending credentials" at all — pending this platform building its own live-depth archival pipeline from today forward, since no broker will ever supply this history externally |
| India VIX NSE methodology sample | Not retrieved in this pass | Flagged for a follow-up documentation pass (not a credentials gap specifically — NSE's VIX methodology PDF is typically public; simply not fetched in this session's scope) |

## 5. Summary

- **2 real, officially-published, populated sample payloads were found and
  quoted verbatim**: Kite's historical-candle array-format response (§1.1) and
  Dhan's historical-candle parallel-array response (§1.2). A third,
  schema-only (unpopulated) official artifact — Dhan's OpenAPI
  `ChartsResponse`/`HistoricalChartsRequest` schema (§1.3) — supplements these
  with exact field types but no example values.
- **8 dataset categories are recorded as `NO SAMPLE AVAILABLE`** (§2): Kite
  live tick/depth, Dhan live tick/depth (both 5-level and 20/200-level), Dhan
  intraday-candle populated example, Angel One historical-candle response,
  Angel One live tick/depth, and any OBI/TFI/microprice/order-book-derived
  value for any provider at any point in time.
- No value in this document was invented to fill a gap; every gap is recorded
  as missing evidence per the Phase 2 mandate.
