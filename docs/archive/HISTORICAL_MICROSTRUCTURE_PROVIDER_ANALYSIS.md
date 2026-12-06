# Historical Microstructure Provider Analysis (Phase 2, Deliverable D)

## 0. Purpose, scope, and method

This document investigates, against each provider's **official documentation only**,
whether top-5/20/200-level order-book depth, individual trade prints, or any
derived microstructure field (midprice, microprice, OBI, TFI, futures lead-lag,
ATM straddle velocity — PDF §8.2's ML feature list, see
`HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §17 and the extracted PDF text at
`options_spec_extracted.txt` lines 1118, 1136, 1674, 1732) can be purchased or
backfilled historically from Zerodha Kite Connect, DhanHQ v2, or Angel One
SmartAPI. No live credentials for any of the three brokers were available in
this environment; **no claim in this document is based on a live API call**.
Every row is tagged with a classification per the Phase 2 mandate:
`SOURCE`, `OFFICIAL-DOC`, `LIVE-API-RESPONSE`, `TEST-RESULT`, `ASSUMPTION`, or
`INFERENCE`. Where a provider's documentation could not be retrieved at all
(Angel One's SmartAPI docs portal is a client-side-rendered React SPA that
returned only an empty shell to both a direct fetch and a Wayback Machine
snapshot — see §4), this is stated explicitly rather than inferred or guessed.

## 1. Top-5 (and beyond) bid/ask depth: live-only vs. historical

| Provider | Depth product(s) | Historical availability | Classification | Evidence |
|---|---|---|---|---|
| Zerodha Kite Connect | 5-level bid/ask depth, delivered only inside `full`-mode (184-byte) WebSocket packets | **Live-only.** The historical candle REST API (`/instruments/historical/:instrument_token/:interval`) returns strictly `[timestamp, open, high, low, close, volume]` — no bid/ask/depth fields exist in that response schema at all. | OFFICIAL-DOC | `kite.trade/docs/connect/v3/historical/` (response structure, fetched verbatim this session — see Deliverable E §1); `kite.trade/docs/connect/v3/websocket/` ("full" mode = 184 bytes, "Market depth structure... five bid entries and five offer entries") |
| DhanHQ v2 | (a) 5-level depth inside the live WebSocket "Full Packet" (code 8); (b) separate "20 Level" live WebSocket product (`wss://depth-api-feed.dhan.co/twentydepth`); (c) separate "200 Level" live WebSocket product (`wss://full-depth-api.dhan.co/twohundreddepth`, NSE Equity & Derivatives only) | **Live-only for all three tiers.** The "Historical Data" doc page (`/charts/historical`, `/charts/intraday`) and its documented `ChartsResponse` schema contain only `open/high/low/close/volume/timestamp/open_interest` parallel arrays — no bid/ask/depth field of any kind, at any of the 5/20/200 granularities. The "Full Market Depth" doc page describes only a WebSocket connection/subscription/binary-packet protocol; it contains no REST or historical-replay endpoint. | OFFICIAL-DOC | `dhanhq.co/docs/v2/live-market-feed/` (Full Packet depth structure: "63-162 Market Depth Structure, 100 bytes, 5 packets of 20 bytes each"); `dhanhq.co/docs/v2/full-market-depth/` (20/200-level WebSocket endpoints, request/response structures); `dhanhq.co/docs/v2/historical-data/` (`ChartsResponse` fields); `api.dhan.co/v2/v3/api-docs` OpenAPI schema (`ChartsResponse`/`HistoricalChartsRequest` — no depth property) |
| Angel One SmartAPI | WebSocket 2.0 streaming with configurable subscription "mode" (per the officially-maintained `smartapi-python` SDK's sample code: `mode = 1/2/3`-style integer modes, mirroring the LTP/Quote/Full pattern common to this SDK family) | **UNVERIFIED for depth specifically — primary docs portal (`smartapi.angelbroking.com/docs/...`) could not be retrieved.** It is a client-rendered single-page app; both a direct fetch and a Wayback Machine snapshot (`web.archive.org/web/20250314181058/.../docs/MarketData`) returned only the empty pre-render HTML shell with no doc text. The only officially-sourced evidence obtained is the PyPI-published `smartapi-python` SDK page (maintained by Angel's own `ab-smartapi` account), which shows a `getCandleData` historical method taking `exchange/symboltoken/interval/fromdate/todate` — **no depth parameter of any kind** — and a WebSocket V2 sample subscribing by `exchangeType`/`tokens` with a numeric `mode`, without documenting the depth-level count or confirming historical depth replay. | OFFICIAL-DOC (SDK page only) / **BLOCKED — ANGEL ONE CREDENTIALS NOT PROVIDED** for the primary docs portal and any live confirmation | `pypi.org/project/smartapi-python/` (fetched verbatim this session); `smartapi.angelbroking.com/docs/MarketData` and `/docs/Historical` (both returned empty SPA shells, confirmed non-renderable by this tool) |

**Conclusion (cross-provider):** Of the two providers whose depth documentation
could actually be read (Kite, Dhan), **both explicitly confirm depth is a
live-WebSocket-only concept with zero historical/backfill counterpart** — this
matches the pre-existing Phase 1 finding in `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md`
§14/§15 (`VERIFIED`, "No historical bid/ask time series exists at all"). Angel
One's equivalent claim could not be independently confirmed from its own docs
site in this pass; it is treated as **UNVERIFIED, not assumed to match the
other two**, pending either a working scrape of the SPA or live sandbox access.

## 2. Trade-level data (individual prints, aggressor side, sequence IDs)

| Provider | What is live-documented | Historical availability | Classification | Evidence |
|---|---|---|---|---|
| Kite Connect | Last Traded Price/Quantity/Average Price/Total Buy-Sell Quantity fields inside `quote`/`full` WebSocket packets (per-tick, not per-trade-print) | Not documented as a retrievable historical trade-print feed; historical API is candle-only (§1) | OFFICIAL-DOC | `kite.trade/docs/connect/v3/websocket/` (quote packet field layout) |
| DhanHQ v2 | Full Packet includes LTP/LTQ/LTT/ATP/Volume/Buy-Sell Qty per tick; no aggressor-side flag or per-trade sequence ID field is documented anywhere in the live packet layout | Not documented as a historical product; Historical Data page covers OHLCV candles only | OFFICIAL-DOC | `dhanhq.co/docs/v2/live-market-feed/` (Full Packet field table) |
| Angel One SmartAPI | Not independently confirmed (docs portal inaccessible, §1) | Not independently confirmed | **BLOCKED — ANGEL ONE CREDENTIALS NOT PROVIDED** (and docs portal inaccessible) | — |

**No provider's official documentation that could be read in this pass
describes an aggressor-side ("buy-initiated"/"sell-initiated") classification
field, a trade-sequence ID, or any individual-trade-print historical archive
product.** This matches `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §17's existing
`UNVERIFIED` finding on Trade Flow Imbalance (TFI): "no classification logic
exists in Service 1" and the PDF itself "does not specify a formula or
exchange-provided field for it."

## 3. Any historical order-book or tick-by-tick archive product (separate from live WS)?

**No.** Across every officially-reachable documentation page for Kite Connect
and DhanHQ (the two providers whose docs this pass could actually read), the
only historical product offered by either broker is **OHLCV (+ optional OI)
candle data** at fixed intervals (`minute`...`day` for Kite;
`1/5/15/25/60-minute`/`day` for Dhan). Neither broker's documentation mentions:

- a historical tick-by-tick replay/archive API,
- a historical order-book snapshot/replay API (at 5, 20, or 200 levels),
- a paid or unpaid "market replay" / "historical feed" product distinct from
  their live WebSocket.

This is consistent with, not merely assumed from, both brokers' explicit
framing of candle data as "archived data" (Kite: "archived data... spanning
back several years") **specifically in OHLCV form**, with depth/tick fields
documented exclusively under their respective live WebSocket sections. Angel
One's equivalent claim remains **UNVERIFIED** per §1 (docs portal inaccessible)
— it is not asserted to match Kite/Dhan without its own evidence, though no
positive evidence of an Angel historical depth product was found either (the
only Angel evidence obtained, the PyPI SDK page, shows no such method).

## 4. Angel One SmartAPI: explicit note on inaccessible documentation

`smartapi.angelbroking.com/docs/MarketData` and `/docs/Historical` are served
as a client-side-rendered React single-page application. A direct fetch
returns a ~2.2 KB HTML shell containing only `<div id="root"></div>` and a
`<noscript>You are not authorize to access this page.</noscript>` fallback —
no doc text. A Wayback Machine snapshot from 2025-03-14
(`web.archive.org/web/20250314181058/...`) was also checked and contains the
same pre-render shell (archive.org captured the page before client-side JS
executed). This tool could not execute the page's JavaScript to retrieve the
rendered documentation text in this session. **Recommended follow-up (not
performed here):** either (a) use a headless-browser-capable fetch tool in a
future pass, or (b) obtain Angel One sandbox credentials and query
`https://apiconnect.angelone.in` directly, since the SDK confirms that base
URL pattern exists. Until then, every Angel-specific depth/trade-level/
historical-archive claim in this document is marked `UNVERIFIED` rather than
assumed to mirror Kite/Dhan.

## 5. Derived fields (midprice, microprice, OBI, TFI, futures lead-lag, ATM straddle velocity)

None of these are directly provided by any broker, confirmed and re-confirmed
by this pass's documentation review, consistent with
`HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §17:

| Derived field | PDF citation | Broker-provided? | Must be derived from |
|---|---|---|---|
| Mid price (`0.5·(Bid1+Ask1)`) | PDF §1.3 | No — not a field in any Kite/Dhan/Angel packet or candle schema reviewed | Live Bid1/Ask1, captured at the moment they arrive |
| Microprice (`(Bid1·Qask,1 + Ask1·Qbid,1)/(Qbid,1+Qask,1)`) | PDF §6.1 Component 1 | No | Live top-of-book price **and** quantity, both sides, same tick |
| Order Book Imbalance (OBI), 5-level | PDF §6.1 Component 1, §8.2 | No | Live 5-level bid/ask quantities (Kite full-mode packet, or Dhan Full Packet) |
| Trade Flow Imbalance (TFI) | PDF §8.2 (name only, no formula given) | No — and no broker documents an aggressor-side/trade-direction field to compute it from directly (tick-rule/Lee-Ready classification would have to be applied to LTP vs. bid/ask) | Live LTP sequence + live bid/ask, tick-rule-classified |
| NIFTY futures–spot basis velocity (`d(F−S)/dt`) | PDF §8.2 | No | Two live (or historical-candle, since both spot and futures OHLC are `VERIFIED` historical series per matrix §1/§2) price series, joined by timestamp |
| ATM straddle velocity | PDF §8.2 context (ATM straddle pricing) | No | Live option quote ticks for the ATM call+put pair, differenced over time |

**Critically: these derived fields can only ever be computed from data that
was captured at the time it existed.** Since no broker offers a historical
depth/trade archive (§§1–3), there is no mechanism — paid, free, or
otherwise — to retroactively compute OBI/TFI/microprice for any historical
period before this platform began capturing its own live depth. This
document does not fabricate, estimate, or back-infer any OBI/TFI/microprice
value from OHLC data, per the Phase 2 mandate's explicit prohibition.

## 6. Live Archival Alternative: can today's live depth already be archived?

Since historical microstructure cannot be purchased or backfilled from any of
the three brokers (§§1–5), the only path to ever accumulating OBI/TFI/
microprice *history* is continuous archival of this platform's **own** live
WebSocket captures, starting from whenever that archival begins. This section
checks, against the current repository's own documentation, whether that
archival already exists today.

**Finding: NO — not today, for depth specifically.** Two independent,
compounding gaps exist:

1. **The Phase 7 Iceberg/data-lake pipeline only archives the historical
   backfill path, not live ticks at all.** `S1_PHASE_7_DATA_LAKE.md` §7
   states explicitly: *"Only the historical backfill path archives today, not
   live tick ingestion. `HistoricalArchiveEventPublisher` is wired into
   `BackfillWorker`/`BackfillTaskCoordinator` only; live WebSocket ticks are
   not archived to the data lake... archiving live ticks was never requested
   and would be a distinct, larger change."* This is a direct, stated,
   in-repository limitation — not an inference by this document.

2. **Even if live-tick archival were added, the archived record schema itself
   has no depth field today.** The Iceberg table's live-verified record
   (`ArchiveCandleRecord`, confirmed end-to-end in `S1_PHASE_7_DATA_LAKE.md`
   §6 with a real Parquet readback: `record_id, canonical_instrument_id,
   provider, trading_symbol, open, high, low, close, volume, source_job_id`
   among 20 typed columns) is **OHLCV-candle-shaped**, mirroring
   `HistoricalArchiveRecord`'s candle-only purpose. It carries no `bids[5]`/
   `asks[5]` structure comparable to `OrderBookDepth` (`S1_DATA_DICTIONARY.md`
   §2). Archiving today's `OrderBookDepth` objects into Iceberg would require
   a **new, distinct record type and Flink job topology** — not a
   configuration change to the existing pipeline.

**What would be required to start accumulating real OBI/TFI/microprice
history going forward** (explicitly not retroactive — no historical depth
exists to backfill):

- A new `ArchiveDepthRecord` (or equivalent) carrying `OrderBookDepth`'s
  `bids[5]`/`asks[5]` (price/quantity/orderCount per level) plus the tick's
  `systemIngressTimestamp`/`exchangeTimestamp`, published from the **live**
  ingestion path (not `BackfillWorker`), which does not exist today per
  finding 1 above.
- A corresponding Flink consumer/Iceberg sink topology for that new record
  type (the existing `flink-datalake` module's candle-shaped sink cannot be
  reused as-is; per `S1_PHASE_7_DATA_LAKE.md` §117+ it is purpose-built
  around `ArchiveCandleRecord`'s flat OHLCV schema).
- A decision on whether to pre-compute OBI/microprice at write time (as the
  PDF's own §6.1 Component 1 component diagram suggests, per
  `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §17's `RECOMMENDED` note) or store
  raw depth only and let S2 recompute on read — this matrix flagged that
  choice as open, not resolved, and this document does not resolve it either.
- Accepting the known, already-documented gap in `OrderBookDepth.empty()`
  (`S1_DATA_DICTIONARY.md` §2: cannot distinguish "0 levels supplied" from "5
  levels, all empty/locked") would propagate into any archived depth history
  unless fixed first — a pre-existing gap, not introduced by this analysis.

**Net conclusion:** The repository's own Phase 7 documentation already
establishes — honestly, in its own words — that live depth is not archived
today. This document's only addition is tracing *why* that specifically
blocks historical OBI/TFI/microprice accumulation: because no broker will
ever supply that history externally (§§1–5), this platform's own live-capture
pipeline is the sole possible source, and it does not yet capture depth at
all, only historical-backfill candles.

## 7. Summary table

| Question | Kite | Dhan | Angel One |
|---|---|---|---|
| Historical depth (any level)? | NO (OFFICIAL-DOC) | NO (OFFICIAL-DOC) | UNVERIFIED (docs inaccessible) |
| Historical trade-level/tick data? | NO (OFFICIAL-DOC) | NO (OFFICIAL-DOC) | UNVERIFIED (docs inaccessible) |
| Separate historical order-book/tick archive product? | NO (OFFICIAL-DOC) | NO (OFFICIAL-DOC) | UNVERIFIED (docs inaccessible) |
| Derived fields (OBI/TFI/microprice/etc.) provided directly? | NO (OFFICIAL-DOC) | NO (OFFICIAL-DOC) | No positive evidence found; not independently confirmed |
| Can this platform archive live depth today? | N/A (platform question) | N/A | N/A — **NO, per `S1_PHASE_7_DATA_LAKE.md` §7 (SOURCE, in-repo)** |
