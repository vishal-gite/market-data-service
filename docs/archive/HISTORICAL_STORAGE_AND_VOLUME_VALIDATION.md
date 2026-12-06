# S1 Historical Storage & Volume Validation — 3 Scenarios (Phase 2, Deliverable G)

> **Documentation-only deliverable. No source code, configuration, or running
> service was touched.** Every figure is classified `SOURCE`, `OFFICIAL-DOC`,
> `ASSUMPTION`, or `INFERENCE` (arithmetic over the former). No figure is presented
> as measured; no `TEST-RESULT` or `LIVE-API-RESPONSE` exists in this document.
> This document reuses `docs\HISTORICAL_PERFORMANCE_AND_SCALE_MODEL.md`'s
> (Phase 1, Deliverable I) bytes/record assumptions and
> `docs\HISTORICAL_BACKFILL_FEASIBILITY.md`'s (Phase 2, Deliverable F) instrument
> and expiry counts wherever the scope matches, rather than re-deriving them.

---

## 0. Reused assumptions and facts (not re-derived here)

| Fact | Value | Classification |
|---|---|---|
| Candle bytes, raw JSON | ~100 B/candle (range 80–120) | `ASSUMPTION` (Phase 1 Deliverable I §2) |
| Candle bytes, Parquet/columnar | ~25 B/candle (range 20–30) | `ASSUMPTION` (Phase 1 Deliverable I §2) |
| Iceberg target file size | 128–256 MB/file (community best practice) | `ASSUMPTION` (Phase 1 Deliverable I §2) |
| NSE trading days/year | **250** (≈21/month) | `ASSUMPTION` (Phase 1 Deliverable I §2) — "common NSE-calendar approximation"; no dedicated NSE trading-day-count API/table was found verified in this repository (Deliverable C §13 found only a holiday-exception table, `exchange_holidays`, not a canonical "N trading days/year" published figure), so 250/yr remains an approximation, not an exchange-sourced constant |
| ATM wing width | 10 strikes each side → 21 strikes × 2 (CE/PE) = 42 contracts/expiry | `SOURCE` — `subscription.options.atm-wing-count: 10` |
| NIFTY expiry cadence | weekly, 52/yr | `SOURCE-derived` — `options_spec_extracted.txt` §1.2 |
| BANKNIFTY expiry cadence | monthly, 12/yr | `SOURCE-derived` — `options_spec_extracted.txt` §1.2 |
| Option contract trading life | NIFTY weekly ≈5 trading days; BANKNIFTY monthly ≈21 trading days | `ASSUMPTION` (Phase 1 Deliverable I §2) |
| Complete historical option-chain snapshot | `NOT_SUPPORTED` by any investigated provider | `SOURCE` — `docs/DHAN_HISTORICAL_API_COVERAGE.md:133` (Phase 1 Deliverable C) |
| Historical bid/ask/depth/trade-level (microstructure) | Live-tick only; **no historical source exists** | `SOURCE` — `docs/HISTORICAL_TARGET_ARCHITECTURE.md` (Phase 1 Deliverable D); Deliverable C §14/§15/§17 |
| Underlying/futures/options 5-year instrument counts | 3 underlyings (NIFTY/BANKNIFTY/VIX spot), 120 futures contracts, 13,440 option instruments | `INFERENCE` — `docs/HISTORICAL_BACKFILL_FEASIBILITY.md` §1–§3 (Phase 2 Deliverable F) |

---

## 1. Scenario A — Minimum viable research dataset

**Composition:** underlying + futures + options candles + reference data (the four
"Feasible" categories from Deliverable F §1, §2, §3, §7). 5-year scope, matching
Deliverable F's instrument counts exactly.

### 1.1 Instrument/contract count assumptions

| Component | Count | Basis |
|---|---|---|
| Underlying spot (NIFTY, BANKNIFTY, India VIX) | 3 instruments | Deliverable F §1 |
| Futures (NIFTY + BANKNIFTY monthly, 5y) | 120 contracts | Deliverable F §2 |
| Options (NIFTY weekly + BANKNIFTY monthly, ATM±10, 5y) | 13,440 instruments | Deliverable F §3 |
| Reference data (calendar rows, instrument-master snapshot rows) | ~tens of thousands of rows, negligible bytes | `ASSUMPTION` — reference tables are dimension-sized, not fact-table-sized; not separately modeled below (see §1.4 note) |

### 1.2 Trading sessions/year and candles/session

**Trading sessions/year ≈ 250**, cited above as an `ASSUMPTION` (Phase 1 Deliverable
I), itself only an approximation of the NSE calendar since this repository's own
verified NSE-calendar artifact (`exchange_holidays`, `SOURCE`) is a holiday
*exception* list, not a published "N sessions/year" constant — so 250/yr is not
independently exchange-sourced, only a common planning round number.

```
candles/session, underlying & futures (1m + daily) = 375 + 1 = 376
candles/session, options (1m + 5m + 15m)           = 375 + 75 + 25 = 475
```
(1m/5m/15m reused from Phase 1 Deliverable I's MEDIUM/HIGH scenario interval set
for options, per Deliverable F §3; 1m+daily reused for underlying/futures, per
Deliverable F §1/§2 — both `ASSUMPTION`.)

### 1.3 Record count

```
Underlying records = 3 instruments × 1,250 trading days(5y×250) × 376 candles/session
                    = 3 × 1,250 × 376 = 1,410,000 rows

Futures records     = 120 contracts × 60 trading-day life(ASSUMPTION) × 376
                     = 120 × 60 × 376 = 2,707,200 rows

Options records (NIFTY weekly)    = 10,920 instruments × 5-day life × 475
                                   = 10,920 × 5 × 475 = 25,935,000 rows
Options records (BANKNIFTY monthly)= 2,520 instruments × 21-day life × 475
                                   = 2,520 × 21 × 475 = 25,137,000 rows
Options records (total)            = 25,935,000 + 25,137,000 = 51,072,000 rows

TOTAL Scenario A candle rows = 1,410,000 + 2,707,200 + 51,072,000 = 55,189,200 rows
                              ≈ 55.2 million rows
```

### 1.4 Storage size estimate

Using Phase 1 Deliverable I's bytes/candle assumptions (raw JSON ~100 B, Parquet
~25 B — both `ASSUMPTION`):

```
raw_bytes     = 55,189,200 × 100 B ≈ 5.52 GB
parquet_bytes = 55,189,200 × 25 B  ≈ 1.38 GB
```

**Reference data** (calendar, instrument-master snapshots, lot sizes): these are
dimension tables, not fact tables that scale with trading sessions. Even a daily
instrument-master snapshot retained for 1,250 trading days, at an assumed ~2,000
rows/snapshot (NSE+NFO+BSE+BFO combined instrument count order of magnitude,
`ASSUMPTION`) and ~200 B/row raw (`ASSUMPTION`, wider than a candle row — includes
symbol strings, lot size, tick size, expiry, strike), is:
```
reference raw ≈ 1,250 × 2,000 × 200 B ≈ 500 MB (raw JSON-equivalent)
reference parquet ≈ 1,250 × 2,000 × 50 B ≈ 125 MB (ASSUMPTION, 4:1 columnar ratio)
```
This is **<10% of the candle volume** and does not materially change the scenario
total; it is called out separately rather than folded silently into the candle
figures above, consistent with the instruction to keep each category's math
visible.

**Scenario A total (candles + reference, raw JSON):** 5.52 GB + 0.5 GB ≈ **6.02 GB**
**Scenario A total (candles + reference, Parquet):** 1.38 GB + 0.125 GB ≈ **1.51 GB**

### 1.5 File count under Iceberg's target convention

```
1.38 GB(options+futures+underlying parquet) / 192 MB(mid-target) ≈ 7.2 → 7–8 files
+ reference-data table(s), likely 1 additional small file (125 MB ≈ 1 file)
≈ 8–9 total Parquet files for the full 5-year Scenario A dataset
```

### 1.6 1-year and 5-year storage growth projection

Scenario A's expiry cadences and session counts are (to first order) uniform across
years, so 1-year volume ≈ 5-year volume ÷ 5 (`INFERENCE`, not independently
re-derived per-year):
```
1-year candle rows   ≈ 55,189,200 / 5 ≈ 11,037,840 rows
1-year raw bytes     ≈ 11,037,840 × 100 B ≈ 1.10 GB
1-year parquet bytes ≈ 11,037,840 × 25 B  ≈ 276 MB
1-year reference     ≈ 500 MB / 5 ≈ 100 MB raw, 25 MB parquet (if snapshotted similarly)

1-year file count (parquet) ≈ 276 MB / 192 MB ≈ 1–2 files
5-year file count (parquet) ≈ 8–9 files (per §1.5)
```

| Horizon | Raw JSON | Parquet | Parquet file count |
|---|---|---|---|
| 1 year | ≈1.2 GB | ≈301 MB | 1–2 |
| 5 years | ≈6.0 GB | ≈1.51 GB | 8–9 |

---

## 2. Scenario B — Advanced options research dataset (A + option-chain snapshots)

**Composition:** everything in Scenario A, **plus** historical point-in-time
option-chain snapshots (all strikes, CE+PE, at a given historical instant).

**Volume for the option-chain-snapshot component: N/A — not applicable.** Per
Deliverable C/F's finding (`docs/DHAN_HISTORICAL_API_COVERAGE.md:133`), **no
provider investigated (Kite, Dhan) offers this capability at all** — Kite's
historical API is a per-instrument candle series, and Dhan's `rollingoption`
endpoint returns only an ATM-relative, band-limited rolling time series, never a
complete point-in-time chain. Estimating bytes/record, records/session, or a
storage footprint for data that cannot be obtained from any current provider would
fabricate a number with no basis.

```
Scenario B storage = Scenario A storage (§1) + N/A (option-chain snapshots)
                    = same totals as Scenario A: ≈6.0 GB raw / ≈1.51 GB parquet (5y)
```

**If this capability is later obtained from a new vendor**, this section should be
re-populated with: instrument/expiry coverage of that vendor, snapshot frequency
(e.g., daily close-of-day chain vs. intraday chain snapshots), strikes/expiry ×
fields/strike × bytes/field, and a proper records/session and storage estimate —
none of which can be responsibly estimated today without a concrete vendor contract
or API spec to anchor the assumptions.

---

## 3. Scenario C — Microstructure research dataset (B + depth/trades/high-frequency)

**Composition:** everything in Scenario B, **plus** depth (5-level bid/ask), LTP/
trade-level ticks, and order-flow fields (OBI inputs, TFI inputs) at full-mode tick
granularity.

**This component is modeled ONLY as a going-forward daily accumulation rate, never
a historical backfill volume — because no historical source exists.** Per
Deliverable D's finding (`docs/HISTORICAL_TARGET_ARCHITECTURE.md`) and Deliverable
C §14/§15/§17: bid/ask and depth are captured **exclusively on live ticks**
(`market_ticks.market_depth` JSONB); `market_candles_1m`/`HistoricalCandleRecord`
store OHLCV+OI only, with no depth, bid/ask, or trade-level fields at all. Kite's
and Dhan's historical REST APIs structurally cannot return microstructure data for
any past date — there is no endpoint to call, not merely a rate-limit or
credentials obstacle. Therefore a "5-year backfill volume" for this component does
not exist as a concept; only "if continuous capture started today, how fast would
it accumulate going forward" is answerable.

### 3.1 Going-forward daily accumulation (reused from Deliverable F §6)

```
monitored universe   = 100 instruments (ASSUMPTION, Deliverable F §6)
tick rate             = ~1 tick/sec/instrument during the 375-min session (ASSUMPTION)
ticks/day             = 100 × 22,500 s = 2,250,000 ticks/day
bytes/tick, raw JSON  = ~200 B (ASSUMPTION — depth array makes this wider than a candle)
bytes/tick, Parquet   = ~50 B (ASSUMPTION, 4:1 columnar ratio, consistent with the
                        candle ratio used elsewhere in this document)
raw volume/day        = 2,250,000 × 200 B ≈ 450 MB/day
parquet volume/day    = 2,250,000 × 50 B  ≈ 112.5 MB/day
```

### 3.2 Going-forward annualized and 5-year PROJECTIONS (explicitly not backfills)

```
trading sessions/year = 250 (ASSUMPTION, §0)
raw/year     = 450 MB/day   × 250 ≈ 112.5 GB/year
parquet/year = 112.5 MB/day × 250 ≈ 28.1 GB/year

IF continuous capture were started today and run forward for 5 years (a
forward-looking planning projection, NOT a historical backfill of existing data,
since none exists before the capture start date):
raw (5y, going-forward)     ≈ 112.5 GB × 5 ≈ 562.5 GB
parquet (5y, going-forward) ≈ 28.1 GB  × 5 ≈ 140.6 GB
```

**Why no historical component exists:** restated per the instruction — Kite and
Dhan's historical candle REST APIs return OHLCV+OI only; there has never been a
retail-broker historical endpoint in this platform's provider set that returns
past bid/ask, depth levels, or trade-level ticks for any date before "now." Any
microstructure research requiring, say, 2021 order-book data cannot be satisfied
by backfill at any cost or rate-limit tolerance — the data was never captured and
no provider offers retroactive access to it.

### 3.3 Scenario C combined storage picture

```
Scenario C (5-year historical backfill component: same as Scenario B, §2)
          = ≈6.0 GB raw / ≈1.51 GB parquet

Scenario C (going-forward microstructure accumulation, if started today and run 5
            years forward — a separate, non-comparable projection)
          = ≈562.5 GB raw / ≈140.6 GB parquet over that forward 5-year window

These two figures are NOT summed into one blended Scenario C total, because they
answer different questions (what can be backfilled today vs. what would accumulate
if live capture began today) and blending them would misrepresent a forward
projection as if it were already-available historical volume.
```

### 3.4 File count under Iceberg's target convention (going-forward projection only)

```
1-year parquet (going-forward) ≈ 28.1 GB / 192 MB(mid-target) ≈ 146 files
5-year parquet (going-forward) ≈ 140.6 GB / 192 MB(mid-target) ≈ 732 files
```
(Far more files than Scenarios A/B's candle-only datasets, reflecting
microstructure's inherently higher record rate — tick-level with embedded depth
arrays vs. per-minute/day OHLCV.)

---

## 4. Cross-scenario summary

| Scenario | Composition | 5-year raw (JSON) | 5-year Parquet | Parquet files (5y) | Basis |
|---|---|---|---|---|---|
| A — Minimum viable | underlying + futures + options + reference | ≈6.0 GB | ≈1.51 GB | 8–9 | Backfillable today (Deliverable F categories 1/2/3/7) |
| B — Advanced options | A + option-chain snapshots | ≈6.0 GB (snapshot component **N/A**) | ≈1.51 GB (snapshot component **N/A**) | 8–9 | Snapshot component `NOT_SUPPORTED` by any provider |
| C — Microstructure | B + depth/trades/high-frequency | ≈6.0 GB backfillable **+ ≈562.5 GB going-forward projection** (not combined) | ≈1.51 GB backfillable **+ ≈140.6 GB going-forward projection** (not combined) | 8–9 (backfill) + ≈732 (going-forward, 5y projection) | Microstructure component is going-forward only, no historical source |

**Single largest volume number in this document:** the Scenario C going-forward
5-year microstructure-accumulation **projection** of **≈562.5 GB raw JSON** (≈140.6
GB Parquet) — explicitly a forward-looking accumulation estimate starting from a
hypothetical "capture begins today" date, not a historical backfill volume, and
built entirely on `ASSUMPTION`-labeled inputs (monitored-universe size, tick rate,
bytes/tick) with no repository configuration or official-doc backing for the rate
itself.

Among genuinely backfillable (historical, non-projected) volumes, the largest is
**Scenario A/B's ≈6.0 GB raw / ≈1.51 GB Parquet** 5-year figure (identical between
A and B, since B's incremental component is `N/A`).

---

## 5. BLOCKED items requiring live verification

| ID | Spec | Blocked by |
|---|---|---|
| B-G1 | Measure actual candle row sizes in the live TimescaleDB hypertable (`market_candles_1m`) to replace the ~100 B/25 B `ASSUMPTION` with a `TEST-RESULT` | Requires a populated production/staging database, not available in this environment |
| B-G2 | Measure actual full-mode tick size and arrival rate for a ~100-instrument universe over one live session, to replace Scenario C's `ASSUMPTION` inputs | No live Kite credentials |
| B-G3 | If a chain-snapshot vendor is onboarded, obtain its documented snapshot frequency and per-snapshot payload size to populate Scenario B's currently-N/A component | No such vendor integration exists today |

All items are `BLOCKED BY EXTERNAL DEPENDENCY`, consistent with
`docs/S1_PHASE_6_HISTORICAL_INGESTION.md` and the Phase 1 closure report's
remaining-blockers section.
