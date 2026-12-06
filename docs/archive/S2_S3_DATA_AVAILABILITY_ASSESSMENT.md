# S2/S3 Data Availability Assessment — ML Forecasting Horizons & S2 Analytics Inputs

## 0. Scope, method, and classification legend

This is a **Phase 2, documentation-only, read-only investigation**. No source code
was changed. No live broker credentials or sandbox access were available in this
environment, so no provider was queried live; anything that would require that is
marked `BLOCKED` or `UNVERIFIED` rather than assumed.

Inputs read in full before this assessment was written:

- `docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md` (Phase 1 Deliverable H — proposed
  dataset manifest/event contract; nothing in it is implemented today).
- `docs/HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` (Phase 1 field-by-field matrix,
  §§1–20), used as the primary evidentiary source for what Service 1 actually
  captures today.
- `C:\Users\vshls\.copilot\session-state\24f5f42d-7e01-42c7-899f-0be0bd89b7c6\files\options_spec_extracted.txt`,
  specifically §8 ("Short-Horizon Option Premium Prediction and Forecasting
  Concepts"), §8.2 ("Horizon-Specific Suitability Matrix (5m, 15m, 30m, and 60m)"),
  and §8.3 ("Limitations and Out-of-Sample Accuracy Measurement").
- `docs/S1_PHASE_7_DATA_LAKE.md`, for the Iceberg `historical.candles` table's
  **daily partitioning on `bucket_start_time`** and its candle-only (no tick, no
  depth) scope.

`docs/EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` and
`docs/HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md` were checked for and **do not
exist in this repository yet** (confirmed via directory listing). This document
therefore states its own findings independently, using the same official-doc /
repository-evidence method as `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md`, rather than
citing those two files as pre-existing.

### 0.1 Classification legend (provenance of each conclusion)

| Tag | Meaning |
|---|---|
| `SOURCE` | Directly quoting or paraphrasing a named repository file/migration/model. |
| `OFFICIAL-DOC` | Grounded in a cited official exchange/regulator circular or NSE whitepaper (via the PDF's own citations), not repository code. |
| `LIVE-API-RESPONSE` | Obtained by calling a live provider API in this environment. **None exist in this assessment** — no credentials were available. |
| `TEST-RESULT` | Obtained by executing a test/build in this repository. **None exist in this assessment** — this is a documentation-only task. |
| `ASSUMPTION` | A stated assumption made explicit because no evidence resolves it either way. |
| `INFERENCE` | A reasoned conclusion drawn by combining two or more `SOURCE`/`OFFICIAL-DOC` facts; flagged so it is not mistaken for either fact alone. |

No conclusion below is tagged `LIVE-API-RESPONSE` or `TEST-RESULT` — consistent with
the "no provider credentials available" constraint. Where the matrix or this
document would ordinarily want live confirmation (e.g., "is `INDIAVIX` actually
subscribed today"), the item is explicitly `UNVERIFIED` or `BLOCKED`, never asserted
as available.

---

## 1. The core structural constraint (applies to every horizon below)

`INFERENCE`, built from two `SOURCE` facts:

1. Service 1's **historical backfill path stores only candle OHLCV+OI** —
   `market_candles_1m` / Iceberg `historical.candles` — at 1m/5m/15m granularity.
   There is **no historical bid/ask, no historical depth, and no historical
   trade-by-trade tick archive** (`HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §14–§16:
   "Depth is a live-tick concept — historical candle backfill does not carry
   bid/ask (only OHLCV+OI)"; "No historical bid/ask time series exists at all —
   only live-tick depth").
2. Service 1's **live path** (`market_ticks`, `NormalizedTick.marketDepth`) *does*
   carry Level-1/Level-2 (5-level) bid/ask depth, LTP, LTQ, `averagePrice`
   (day-VWAP-to-date), and total buy/sell quantity — but **only while a live
   ingestion session is running and only for whatever retention window operators
   configure for `market_ticks`** (not addressed by Phase 7's Iceberg archive,
   which only consumes the candle topic per `S1_PHASE_7_DATA_LAKE.md`).

Consequence: **every PDF §8.2 feature that is microstructure-derived (built from
depth, trade-aggressor-side classification, or sub-minute tick snapshots) cannot be
computed from today's historical archive at all** — it can, at best, be computed
**prospectively**, starting from whenever a dedicated live-tick-depth retention
pipeline is stood up, and only for data captured after that point. This is the
single dominant fact governing the horizon tables in §2.

---

## 2. Horizon-by-horizon feature availability

Feature list and horizon assignment per PDF §8.2 (`OFFICIAL-DOC`, as this matrix
treats the PDF as the requirements specification, not as proof Service 1 implements
anything).

### 2.1 Next 5 Minutes

| PDF §8.2 feature | Required source fields | Provider availability (today) | Required granularity | Missing information | Calculable today vs. prospective-only | Point-in-time alignment feasibility |
|---|---|---|---|---|---|---|
| Microprice deviation (`P_micro − P_mid`) | Level-1 bid/ask price+qty | `SOURCE`: Level-1 bid/ask exists only on the **live** tick path (`OrderBookDepth`/`DepthEntry`, matrix §14); **not archived historically** | Tick-level / sub-second | No historical bid/ask time series at all | **Prospective only** — requires a new live-tick-depth retention/archival pipeline that does not exist today; cannot be backfilled for any past date | **Not feasible today**: nothing to align, no historical record exists. Once a tick-depth archive exists, alignment is feasible only if that archive stamps an unambiguous event time (exchange timestamp) per snapshot, distinct from candle `bucketStartTime` semantics |
| 5-level Order Book Imbalance (OBI) | 5-level bid/ask qty, both sides | `SOURCE`: raw 5-level depth is `VERIFIED` **live-only** (matrix §15); OBI itself is **not pre-computed or stored** anywhere (matrix §17, classified `RECOMMENDED`) | Tick-level, 5-second snapshots per PDF §8.2 model description | Historical depth archive; the OBI computation itself (currently must be computed by a consumer on read) | **Prospective only** | Same as above — no historical snapshot stream exists to align against. PDF §8.3 itself separately warns OBI signal quality degrades beyond 5–10 minutes even when live, due to Level 3–5 spoofing/phantom liquidity — a reliability caveat independent of the archival gap |
| Trade Flow Imbalance (TFI) | Trade-by-trade prints classified buy-/sell-initiated (tick rule or Lee-Ready) | `SOURCE`: matrix §17 classifies this `UNVERIFIED` — "no classification logic exists in Service 1," and the PDF itself gives no formula (unlike OBI) | Tick-level, every trade print | No trade-level archive at all (historical or live) with aggressor-side tagging; no classification algorithm implemented; **ownership ambiguous** (Service 1 vs Service 2 undecided per PDF) | **Prospective only, and only after both** (a) a trade-tick archive is built and (b) a tick-rule/Lee-Ready classifier is implemented somewhere in the pipeline — neither exists | Not feasible today for the same reason as above, plus an additional open design question (who computes TFI) that must be resolved before alignment can even be designed |
| NIFTY Futures basis velocity, `d(F−S)/dt` | Spot OHLC (§1, `VERIFIED`) + Futures OHLC (§2, `VERIFIED`), joined by timestamp | `SOURCE`: both input series are `VERIFIED` and **historically backfillable** (candle-level); the **velocity itself is not pre-computed** (matrix §17, `RECOMMENDED`) | 1m/5m candle granularity is sufficient for this one feature (it does not need sub-minute depth) | A pre-joined spot+futures time series (requires a consumer-side join; "no pre-joined table exists" per matrix §17) | **Calculable today** from archived candle history, subject to the join being implemented by the consumer | **Feasible**, with care: both series must be joined on the *same* `bucketStartTime`, and the consumer must only use bars with `bucketStartTime + interval <= T` (i.e., the fully-closed, non-partial candle) to avoid look-ahead; `isClosed`/`isSynthetic` flags (matrix §1/§4) must be checked |
| ATM straddle tick velocity | CE+PE premium ticks for the ATM strike, sub-minute | `SOURCE`: option CE/PE OHLC is `VERIFIED` at candle level (matrix §4); **no historical tick-level premium series exists** (only live ticks, matrix §16) | Tick-level ("velocity" implies sub-candle resolution) | Historical tick archive for option premiums specifically | **Prospective only** for genuine tick velocity; a **degraded, candle-level proxy** (e.g., 1m close-to-close change) is calculable today but is not the same signal the PDF specifies | Candle-level proxy: feasible (same closed-candle discipline as above). True tick velocity: not feasible without a new archive |

**Net assessment for 5m horizon:** 4 of 5 listed features (microprice deviation,
OBI, TFI, ATM straddle tick velocity) require tick/depth-level historical data that
**does not exist today and cannot be backfilled retroactively** — only the futures
basis velocity feature is genuinely computable today from existing archives. This
is `INFERENCE`, combining matrix §14–§17's `VERIFIED`/`RECOMMENDED`/`UNVERIFIED`
findings with the PDF §8.2 feature list for this horizon.

### 2.2 Next 15 Minutes

| PDF §8.2 feature | Required source fields | Provider availability (today) | Required granularity | Missing information | Calculable today vs. prospective-only | Point-in-time alignment feasibility |
|---|---|---|---|---|---|---|
| 1m/5m/15m realized variance ratios | Candle OHLC (close-to-close returns) at 1m/5m/15m | `SOURCE`: all three intervals `VERIFIED` and historically backfillable (matrix §1) | Candle-level (1m/5m/15m), no tick/depth needed | None beyond standard backfill-credential caveats (matrix notes real backfill against live credentials is `BLOCKED` in this environment, not a schema gap) | **Calculable today** from existing archive, subject to credentialed backfill actually having been run | **Feasible** using only `isClosed=true` candles at or before T, aggregated per the daily `bucket_start_time` Iceberg partition — no look-ahead risk if only fully-closed bars are read |
| Strike-level ΔOI / Volume velocity | Per-strike/expiry CE & PE OI and volume, consecutive candles | `SOURCE`: per-contract OI and volume both `VERIFIED` (matrix §3/§5); the **delta/velocity itself is not stored** (matrix §17, `RECOMMENDED`) | Candle-to-candle (1m/5m), per individual option contract — not chain-wide | A derivative (first-difference) computation; no pre-joined/pre-differenced table | **Calculable today**, computed client-side from archived per-contract candles | **Feasible** with the same closed-candle discipline; OI is a point-in-time snapshot at candle close (matrix §3), so ΔOI across adjacent closed candles is well-defined and does not leak future information |
| Put-Call Ratio velocity (`dPCR/dt`) | Chain-wide `ΣOI_PE / ΣOI_CE` across all strikes for an expiry, over time | `SOURCE`: per-contract OI `VERIFIED` (matrix §5); **chain-wide aggregation is not performed by Service 1** (matrix §5/§17, `RECOMMENDED`); requires enumerating "the full chain for this underlying/expiry at this instant" | Candle-to-candle, full-chain breadth (every live strike, not a subset) | A chain-completeness guarantee — if any strikes in the chain are missing from the backfill/subscription set, PCR is silently wrong, not just incomplete | **Calculable today only if full-chain coverage is confirmed**; this document cannot confirm full-chain subscription/backfill coverage without live access — `UNVERIFIED` | Alignment itself is feasible (closed-candle discipline as above) **conditional on** chain completeness being verified operationally; this is a data-completeness risk, not a point-in-time-leakage risk |
| Distance from intraday VWAP | Running intraday VWAP (or `averagePrice` proxy) | `SOURCE`: `averagePrice` (whole-day VWAP-to-date) is `VERIFIED` but **live-tick only** — "not individually documented as nullable beyond the model... Live-only snapshot concept, not a backfillable time series beyond what candle OHLC already covers" (matrix §16) | Tick-level for the true VWAP-to-date field; a candle-level proxy (cumulative volume-weighted close) could be approximated from archived OHLCV | **Historical `averagePrice` time series does not exist**; only a derived candle-level approximation is calculable today, which is **not** the exact field the PDF references | Exact feature: **prospective only** (needs live-tick retention). Approximate proxy: **calculable today**, with a caveat it is a different quantity, not an exact substitute | Proxy version: feasible under closed-candle discipline. Exact version: not feasible without a new archive |

**Net assessment for 15m horizon:** 2 of 4 features (realized variance ratios,
ΔOI/volume velocity) are genuinely computable today from the existing archive.
PCR velocity is conditionally computable pending **chain-completeness**
verification (an operational, not schema, question). VWAP-distance is only
approximately computable today; the PDF's exact whole-day-VWAP-to-date field has
no historical time series.

### 2.3 Next 30 Minutes

| PDF §8.2 feature | Required source fields | Provider availability (today) | Required granularity | Missing information | Calculable today vs. prospective-only | Point-in-time alignment feasibility |
|---|---|---|---|---|---|---|
| Time-of-day seasonality multiplier `s(t)` | A time-of-day calendar/bucket label plus enough historical candle history per time-bucket to estimate the U-shaped intraday curve | `SOURCE`: candle `bucketStartTime` (`VERIFIED`, matrix §1) carries exact time-of-day; `exchange_holidays`/`special_trading_sessions` (`VERIFIED`, matrix §13) support correct session-boundary handling | Candle-level (1m/5m), aggregated across many historical trading days to fit `s(t)` | None structurally — this is a derived statistic over existing `VERIFIED` fields, not a new field type; **sufficient historical depth** (enough trading days archived) is an operational question this document cannot verify without live access | **Calculable today**, assuming sufficient archived history exists; estimation quality improves prospectively as more days accumulate | **Feasible**: `s(t)` is estimated from past-only data (strictly rolling/expanding window ending before T) and applied to the current time-of-day bucket — a textbook point-in-time-safe design as long as the estimation window is enforced to exclude data at/after T |
| Net Dealer GEX distance to Zero-Gamma flip | Chain-wide OI × Greeks (Γ) aggregation | `OFFICIAL-DOC`/`SOURCE`: Greeks are explicitly out of Service 1's scope by design (matrix §19, `NOT_SUPPORTED` — "Service 1's job is confined to capturing the raw inputs... it must never compute or store Δ/Γ/Θ/ν/ρ") | Would be periodic (PDF: "every 5 seconds") chain-wide | Greeks computation entirely (a Service 2 responsibility); Service 1 only supplies the raw OI inputs | **Not calculable by Service 1 at all, today or prospectively** — this is correctly out of scope; S2 must compute it from S1's raw OI feed plus its own Greeks engine | N/A for Service 1 directly; once S2 produces this derived series, alignment feasibility depends entirely on S2's own point-in-time discipline, which is out of scope for this assessment |
| 25-Delta Risk Reversal Z-score (`RR25`) | Calibrated SVI vol surface + Greeks, both Service-2-owned | `OFFICIAL-DOC`/`SOURCE`: matrix §17, `NOT_SUPPORTED` for Service 1 — "requires calibrated SVI surface and Greeks, both Service-2-owned" | Periodic (PDF: SVI re-calibration every 5 seconds) | Same as GEX row — entirely Service-2 scope | **Not calculable by Service 1**; Service 1 supplies only the underlying option premium/OI raw inputs (§4/§5 of the matrix) that feed Service 2's SVI calibration | N/A for Service 1; downstream of S2's own surface-calibration pipeline |

**Net assessment for 30m horizon:** the seasonality multiplier is genuinely
computable today from existing archived candle history (subject to sufficient
historical depth, which is an operational verification item, not a schema gap).
The other two features (GEX distance, RR25) are **correctly out of Service 1's
scope entirely** — they depend on Service 2's Greeks/vol-surface engine, which has
no bearing on Service 1's historical-data completeness one way or the other.

### 2.4 Next 60 Minutes

| PDF §8.2 feature | Required source fields | Provider availability (today) | Required granularity | Missing information | Calculable today vs. prospective-only | Point-in-time alignment feasibility |
|---|---|---|---|---|---|---|
| India VIX vs ATM IV spread | India VIX index value (§10) + Service-2-computed ATM IV (§19) | `SOURCE`: India VIX ingestion is schema-generic and **could** work with zero schema change, but matrix §10 classifies it `CONDITIONAL` — "no evidence was found confirming INDIAVIX is actually included in the subscribed/backfilled instrument set today"; ATM IV is `NOT_SUPPORTED` for Service 1 by design (§19) | Candle/tick-level for VIX (if subscribed); periodic for S2's ATM IV | Whether `INDIAVIX` is actually in the live `active_subscriptions`/backfill set — an **operational configuration fact this document cannot verify without live access** (`UNVERIFIED`, not `BLOCKED`, since the schema itself is not the obstacle) | VIX half: **calculable today only if subscription coverage is confirmed** — currently `UNVERIFIED`. ATM-IV half: supplied entirely by Service 2, out of Service 1's scope | VIX half: feasible under closed-candle discipline, pending subscription confirmation. IV half: depends on S2's own point-in-time discipline — out of scope here |
| Near-to-next month IV term slope | Service-2-computed IV at two expiries | `OFFICIAL-DOC`/`SOURCE`: entirely Service 2's output (matrix §19) | N/A for Service 1 | Entirely out of Service 1's scope | **Not calculable by Service 1**; Service 1 can only supply the raw option premiums (§4) across near/next-month series that feed S2's IV solver | N/A for Service 1 |
| Constituent breadth (Advance/Decline & heavyweight bank/IT futures flow) | OHLC+volume for index-constituent stocks and heavyweight single-stock futures | `SOURCE`: single-stock spot OHLC (§1) and single-stock futures OHLC (§2) are both `VERIFIED` and instrument-agnostic in the backfill schema; **no "constituent set" or index-membership mapping is confirmed present** — this document found no evidence (in the files read) of an index-constituent-membership reference table | Candle-level (1m/5m), across potentially dozens of constituent instruments simultaneously | An index-constituent membership table/mapping (which stocks compose NIFTY/BANKNIFTY and in what weight, and how that membership changes over time) — **not confirmed to exist**, separate from the raw per-stock OHLC which does exist | **Partially calculable today**: if the constituent set and weights are supplied externally (e.g., hard-coded or maintained outside Service 1), the underlying OHLC/volume per constituent is archivable and usable; without a maintained membership table, this is `UNVERIFIED` | Feasible for the OHLC inputs under closed-candle discipline; the membership-mapping gap is a correctness risk (wrong/stale constituent list), not a point-in-time-leakage risk |
| Exact 60-minute `T_eff` decay | Precise effective-variance-time calculation requiring an exact NSE/BSE holiday/session calendar | `SOURCE`: `exchange_holidays`/`special_trading_sessions` are `VERIFIED` (matrix §13); PDF explicitly requires "an exact NSE/BSE holiday calendar" for `T_eff` | Day-level calendar lookups, no tick/depth needed | Matrix §13 flags the **standard continuous-session-hours constant (09:15–15:30 IST)** itself as `UNVERIFIED` as a queryable schema row (only holidays and *special* sessions are confirmed stored as data; standard hours may be hard-coded rather than data-driven) | **Calculable today** for the holiday/special-session component; the standard-session-hours component is `UNVERIFIED` as a stored, queryable fact (vs. a hard-coded constant) | Feasible in principle (calendar facts are static and known well in advance, so no look-ahead risk), contingent on confirming where standard session hours actually live in code |

**Net assessment for 60m horizon:** the calendar-driven (`T_eff`) and basis-type
inputs are the most solid of the four horizons because they rely on the
already-`VERIFIED` calendar tables and candle archive rather than microstructure
data. The VIX-vs-ATM-IV spread and constituent-breadth features carry **unresolved
operational/coverage questions** (VIX subscription status; constituent-membership
mapping) that are `UNVERIFIED`, not confirmed either way.

### 2.5 Cross-horizon summary table

| Horizon | Features genuinely calculable today from existing historical archive | Features blocked on tick/depth history that does not exist (prospective-only at best) | Features entirely out of Service 1 scope (Service 2-owned) | Features `UNVERIFIED` pending an operational/config confirmation this environment cannot provide |
|---|---|---|---|---|
| 5m | Futures basis velocity (1 of 5) | Microprice deviation, OBI, TFI, ATM straddle tick velocity (4 of 5) | — | — |
| 15m | Realized variance ratios, ΔOI/volume velocity (2 of 4, candle-level) | VWAP-distance exact field (live-tick `averagePrice` time series) | — | PCR velocity (chain-completeness) |
| 30m | Seasonality multiplier `s(t)` (1 of 3) | — | GEX distance to zero-gamma, 25-Delta RR Z-score (2 of 3) | — |
| 60m | `T_eff` decay calendar component; basis-type inputs | — | Near-to-next IV term slope (IV half) | India VIX subscription status, constituent-membership mapping, standard-session-hours storage |

**The 5-minute horizon is by far the most at-risk**, with 4 of its 5 PDF-listed
features fundamentally dependent on historical order-book depth and trade-level
data that Service 1's architecture (candle-only historical archive; live-only,
unretained depth) does not capture and cannot retroactively produce. This is
`INFERENCE` from matrix §14–§17 combined with PDF §8.2's own feature list.

---

## 3. Point-in-time alignment feasibility — general finding

`INFERENCE`: For **every feature calculable from the existing candle archive**
(futures basis velocity, realized variance, ΔOI/volume velocity, seasonality
multiplier, `T_eff` calendar component), point-in-time correctness **is
achievable** provided a consumer enforces two already-available guarantees:

1. Only read candles with `isClosed = true` and `bucketStartTime + interval <= T`
   (never a still-forming or synthetic/gap-filled bar — `isSynthetic` must also be
   checked, per matrix §1/§4's "Known limitations" notes).
2. Join across instruments (e.g., spot+futures, or multiple option strikes) **on
   matching `bucketStartTime`**, not on ingestion/arrival time, since the Iceberg
   archive's **daily partition is on `bucket_start_time`** (`SOURCE`,
   `S1_PHASE_7_DATA_LAKE.md` §3: "Daily partitioning on `bucket_start_time`...
   appropriate for time-series candle data"). The daily-partition granularity does
   not itself threaten point-in-time correctness (partitioning is a storage/query
   optimization, not a timestamp-semantics change) — but it does mean any
   cross-day rolling window (e.g., the 30m-horizon seasonality estimator, or a
   multi-day realized-variance window) must be implemented as a query that spans
   multiple daily partitions correctly, which has not been independently verified
   at the query-engine level in this pass (`UNVERIFIED`).

For **every feature requiring tick/depth data** (5m horizon's four at-risk
features, and the 15m horizon's exact VWAP-distance field), point-in-time
alignment is **not assessable at all today** because no historical record exists
to align — the question is moot until a live-tick-depth retention/archival
pipeline is designed and built, at which point its own event-time semantics
(exchange timestamp vs. ingestion timestamp) would need to be verified
independently, since this is a materially different retention path than the
existing candle archive's `bucketStartTime` convention.

---

## 4. S2 requirement-area assessment (against `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md`)

| S2 requirement area | Raw inputs needed | Can Service 1 supply today? | Status |
|---|---|---|---|
| **Pricing** (BSM/Black-76 `V̂` output) | Option OHLC/premium (`VERIFIED`, matrix §4); Futures OHLC for Black-76's `F` (`VERIFIED`, matrix §2, but basis `F−S` itself not pre-computed); risk-free rate `r` (matrix §11); dividend yield `q` (matrix §12) | **Partially.** Premium and futures/spot OHLC: yes. Risk-free rate and dividend yield: **no ingestion path exists at all** | `RECOMMENDED-pending-schema-change` for premium/OHLC inputs (already satisfied in principle, pending confirmed live backfill); **BLOCKED** for `r` and `q` — genuinely new, non-broker data sources with zero existing integration |
| **IV calculations** | Option premium (`VERIFIED`, §4); bid/ask for mid-quote IV solving (`VERIFIED` but live-tick-only, §14); India VIX for cross-check (`CONDITIONAL`, §10) | Premium: yes, historically. Bid/ask: **live-only, no historical time series** — any historical IV-recomputation backtest cannot be done from archived data alone (matrix §19 explicitly states this) | **BLOCKED** for historical IV backtesting specifically (no historical bid/ask); `RECOMMENDED-pending-schema-change` for live/forward-looking IV solving once bid/ask retention is added |
| **Greeks** | OHLC + bid/ask + IV + risk-free rate, per PDF §2.1/§2.5 | OHLC: yes. Bid/ask: live-only. IV: **not produced by Service 1 at all** (by design, §19 `NOT_SUPPORTED`). Risk-free rate: **no table exists** (§11, confirmed by this assessment's own grep — no RBI/FBIL/T-bill ingestion found anywhere in the matrix's inspected evidence) | **BLOCKED** — Greeks computation is explicitly out of Service 1's scope, and two of its four required raw inputs (bid/ask history, risk-free rate) are themselves unavailable historically/at all; this is a compound gap, not a single missing field |
| **Volatility analytics** (realized vol, VRP, surface) | Candle OHLC for realized vol (`VERIFIED`); India VIX for VRP (`CONDITIONAL`); IV surface points (Service-2-owned, `NOT_SUPPORTED`) | Realized-vol inputs: yes. VIX: pending subscription confirmation. Surface: not Service 1's job | Realized-vol component: supplied today. VIX component: `RECOMMENDED-pending-schema-change` (confirm/enable subscription — no code change needed per matrix §10, only operational verification). Surface component: **BLOCKED**, correctly out-of-scope for S1 |
| **Market regime detection** | Candle OHLCV across multiple instruments/timeframes; calendar (`VERIFIED`); India VIX (`CONDITIONAL`) | Mostly yes, modulo the same VIX-subscription caveat | **RECOMMENDED-pending-schema-change** only for the VIX-subscription confirmation; otherwise largely supplied today |
| **Direction/range forecasting** | See §2 horizon tables above — a mix of candle-derivable features (OK) and microstructure features (gap) | Mixed — depends entirely on which horizon/feature; see §2.5 summary table | **Mixed**: `RECOMMENDED-pending-schema-change` (and genuinely achievable) for candle-derived features at all horizons; **BLOCKED** for the 5m-horizon microstructure features specifically, pending a new live-tick-depth retention pipeline |
| **Option premium forecasting** (PDF §8 hybrid model) | All of §2's horizon-specific features, feeding the Black-76/Taylor-expansion reprojection | Same mixed picture as direction/range forecasting, compounded by the pricing/Greeks/IV gaps above (the model also needs `r`, `q`, and Service-2 Greeks as inputs to re-price, not just the forecasting features themselves) | **Mixed, with the 5m horizon being `BLOCKED`-adjacent** (most features structurally unavailable) and 15m/30m/60m being predominantly `RECOMMENDED-pending-schema-change` or already supplied, modulo the standing risk-free-rate/dividend/bid-ask-history gaps that affect the *re-pricing* step regardless of horizon |
| **Risk analytics** (portfolio Δ_net, hedge bands, margin) | Greeks (per above, `BLOCKED`-dependent); lot size/tick size (`VERIFIED`, §18); settlement type (`NOT_SUPPORTED` — no schema field at all, §18) | Lot/tick size: yes. Settlement type: **no field exists anywhere** — "a genuine, previously unidentified schema gap" per matrix §18. Greeks: see above | **BLOCKED** for anything requiring Greeks or settlement type; `RECOMMENDED-pending-schema-change` for adding a `settlement_type` column (low-effort, high-value per matrix §18); contract-economics (lot/tick size) already supplied |

---

## 5. Explicit conservatism statement

Per the task owner's direct instruction, this document does **not** claim every PDF
§8.2 feature is computable merely because *some* of its ingredients exist. Where a
feature's full input set spans a `VERIFIED` field and a `NOT_SUPPORTED`/`CONDITIONAL`/
missing field (e.g., VIX-vs-ATM-IV spread, risk-free-rate-dependent pricing/Greeks),
the feature as a whole is marked at the level of its **weakest** required input, not
its strongest. No `UNVERIFIED` item above is upgraded to a positive availability
claim without a stated, named piece of evidence.

---

## 6. Answer to the task's closing question

**Most at-risk horizon:** the **5-minute horizon** is overwhelmingly the most at
risk — 4 of its 5 PDF-specified features (microprice deviation, 5-level OBI, TFI,
ATM straddle tick velocity) require historical order-book-depth or trade-level
tick data that Service 1's architecture does not capture historically today and
cannot retroactively reconstruct; only the futures basis velocity feature at that
horizon is genuinely computable from the existing candle archive. The 15-minute
horizon carries a secondary, narrower risk on its exact VWAP-distance feature
(live-tick-only `averagePrice`), while 30m and 60m are comparatively solid, their
remaining gaps being either correctly out of Service 1's scope (GEX, RR25, IV term
slope — Service 2's job) or operational-confirmation items (VIX subscription
status, constituent-membership mapping) rather than structural archive gaps.

**Single most critical S2 input gap:** the **risk-free rate (`r`)** — it is a
direct, unconditional input to the Black-76/BSM pricing engine and to every Greeks
calculation, it has **zero ingestion path today** (no RBI/FBIL/T-bill feed, no
schema field, classified `NOT_SUPPORTED` in the matrix), and unlike the
microstructure gap (which only blocks a subset of forecasting features),
its absence blocks **pricing and Greeks outright regardless of horizon** — every
downstream S2 computation that re-prices an option (including the PDF's own §8
hybrid-forecasting re-projection step `V̂t+τ = VBSM(...)`) is affected.
