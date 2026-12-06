# S1 Historical Backfill — 5-Year Feasibility Estimate (Phase 2, Deliverable F)

> **Documentation-only deliverable. No source code, configuration, or running
> service was touched to produce this document.** Every figure below is classified
> explicitly as `SOURCE` (actual repository configuration/code), `OFFICIAL-DOC`
> (a provider's published documentation), `ASSUMPTION` (a stated, reasoned estimate
> with no repository or official-doc backing), or `INFERENCE` (a conclusion derived
> by combining SOURCE/OFFICIAL-DOC facts with explicit arithmetic). **No number here
> is a `LIVE-API-RESPONSE` or `TEST-RESULT` — no live Kite/Dhan/Angel credentials are
> available in this environment, and every item that would require one is marked
> `BLOCKED` with an exact, re-runnable test spec.**

This document builds on, and does not re-derive, the real-config facts already
established in `docs\HISTORICAL_PERFORMANCE_AND_SCALE_MODEL.md` (Phase 1,
Deliverable I) and the field-level classifications in
`docs\HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` (Phase 1, Deliverable C). Where this
document repeats a Phase 1 number, it is tagged `SOURCE (Phase 1 Deliverable I)` or
`SOURCE (Phase 1 Deliverable C)` rather than re-citing the underlying file every time.

---

## 0. Inputs reused verbatim from Phase 1 (not re-derived here)

| Fact | Value | Classification |
|---|---|---|
| Kite historical rate limit | configured default **3 req/s**, validated range **1–10 req/s** | `SOURCE` — `application.yml` → `provider.kite.historical-max-requests-per-second`; `ApplicationProperties.Kite @Min(1) @Max(10)` |
| Dhan historical rate limit | validated range **0–5 req/s**, default **0 (disabled)** | `SOURCE` — `application.yml` → `provider.dhan.max-requests-per-second`; `ApplicationProperties.Dhan @Min(0) @Max(5)` |
| Dhan operational status | **implemented in code, deactivated by operator policy** ("DhanHQ must not be activated per mandate") | `SOURCE` — `docs/S1_PROVIDER_CAPABILITY_MATRIX.md` |
| Backfill chunk window | `HistoricalDateChunker` — **60 calendar days/chunk**, one chunk = one API request per instrument+interval | `SOURCE` — `application.yml` → `historical.backfill.max-chunk-days: 60` |
| Backfill concurrency | `BackfillTaskCoordinator` fixed pool of **2** (`maxConcurrentRequests`) | `SOURCE` — `application.yml` → `historical.backfill.max-concurrent-requests: 2` |
| ATM wing width | **10 strikes each side of ATM** → 21 strikes × 2 (CE/PE) = **42 contracts/expiry** | `SOURCE` — `application.yml` → `subscription.options.atm-wing-count: 10`, combined per Phase 1 Deliverable I §2 |
| Expiry cadence | NIFTY: **weekly** (52/yr); BANKNIFTY/FINNIFTY/MIDCPNIFTY/single stocks: **monthly only** (12/yr), no weekly | `SOURCE-derived` — `options_spec_extracted.txt` §1.2, citing `[SEBI-1]`, `[NSE-2]` |
| Option contract trading life | Weekly ≈ 5 trading days; monthly ≈ 21 trading days — both ≤ the 60-day chunk window ⇒ 1 chunk/instrument/interval | `ASSUMPTION` (Phase 1 Deliverable I §2) |
| Futures contract trading life (sizing only) | ≈ 60 trading days (one chunk) | `ASSUMPTION` (Phase 1 Deliverable I §2) |
| NSE trading days/year | 250 (≈21/month) | `ASSUMPTION` (Phase 1 Deliverable I §2) — "common NSE-calendar approximation" |
| Session length | 375 minutes/day (09:15–15:30 IST) | `ASSUMPTION` (Phase 1 Deliverable I §2) |
| Candle bytes, raw JSON | ~100 B/candle (range 80–120) | `ASSUMPTION` (Phase 1 Deliverable I §2) |
| Candle bytes, Parquet | ~25 B/candle (range 20–30) | `ASSUMPTION` (Phase 1 Deliverable I §2) |

New facts obtained specifically for this deliverable:

| Fact | Value | Classification |
|---|---|---|
| Kite access-token expiry | **06:00 IST daily, no auto-refresh** (a documented Kite platform limitation, not a repo choice) | `SOURCE` — `docs/S1_PHASE_0_BASELINE.md:94`, citing `auth/service/KiteAuthServiceImpl.java:64-184`, `auth/scheduler/AuthSessionScheduler.java:25-45` |
| Kite historical REST official range/endpoint docs | Endpoint `GET /instruments/historical/:instrument_token/:interval`; documented intervals `minute, 3minute, 5minute, 10minute, 15minute, 30minute, 60minute, day`; **the fetched official reference page does not state a per-interval maximum date-range window** (e.g., "minute data limited to N days") — only the endpoint, parameters, and an example | `OFFICIAL-DOC` — `https://kite.trade/docs/connect/v3/historical/` (fetched directly, full page content reviewed) |
| Kite interval-specific range ceilings (commonly reported: ~60 days for `minute`, longer for coarser intervals) | **Not found in the official reference page fetched in this pass** — these figures are widely cited in third-party/community sources but are **not** confirmed from Zerodha's own published reference text retrieved here | `INFERENCE` — treated as `UNVERIFIED` for this document; see §1.1 note. The repo's own `HistoricalDateChunker` 60-day chunk (`SOURCE`, table above) is used as the operative request-sizing constraint regardless, since it is ≤ any publicly reported Kite ceiling and is the actual mechanism the codebase uses |
| Kite rate-limit HTTP behaviour | `429` = "Too many requests to the API (rate limiting)"; `403`/`TokenException` = "expiry or invalidation of an authenticated session... clear the user's session and re-initiate a login" | `OFFICIAL-DOC` — `https://kite.trade/docs/connect/v3/exceptions/` |
| Dhan intraday chunk window | Repo-side **`MAX_INTRADAY_REQUEST = Duration.ofDays(90)`** self-imposed chunking for `/v2/charts/intraday` | `SOURCE` — `docs/DHAN_HISTORICAL_API_COVERAGE.md:114`. **Caveat, stated explicitly in that same source document: this is a repo-side defensive choice, not a confirmed Dhan-imposed limit** — `UNVERIFIED` as a provider constraint |
| Dhan rolling-options request shape | `expiryCode` ∈ {1,2,3} (near/next/far, relative ordinal only); `strike` ∈ {`ATM`, `ATM±3~3`, `ATM±10~10`} (ATM-relative band only, no absolute strike) | `OFFICIAL-DOC` (Dhan's own OpenAPI spec, `api.dhan.co/v2/v3/api-docs`) as reproduced in `docs/DHAN_HISTORICAL_API_COVERAGE.md:38-39` |
| Dhan rolling-options endpoint implementation status in this repo | **Zero references** anywhere in `src/main/java`/`src/test/java` — endpoint exists at Dhan but is **not implemented** in this codebase | `SOURCE` — `docs/DHAN_HISTORICAL_API_COVERAGE.md:131` |
| Complete historical option-chain snapshot (all strikes, CE+PE, one point in time) | **`NOT_SUPPORTED`** by any provider investigated (Kite historical candle API has no chain-snapshot endpoint; Dhan's `rollingoption` returns a band-limited time series, never a full chain) | `SOURCE` — `docs/DHAN_HISTORICAL_API_COVERAGE.md:133`; `docs/HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §0.2 classification scheme |
| Historical bid/ask/market-depth | Captured **only for live ticks** (`market_ticks.market_depth` JSONB); **not implemented** for historical candles — `HistoricalCandleRecord`/`market_candles_1m` store OHLCV+OI only, never depth | `SOURCE` — `docs/HISTORICAL_TARGET_ARCHITECTURE.md` (Phase 1 Deliverable D) rows on "Top-of-book bid/ask" and "184-byte Kite Full Mode packet fields" |

### 0.1 Retry/overhead assumption used throughout

**+15% retry/overhead buffer is applied to every request count below** (`ASSUMPTION`,
stated once here, not re-derived per category): real backfills see transient 5xx/429
responses, provider timeouts, and chunk re-fetches for gap detection, none of which
can be measured without live credentials. 15% is a round, conservative planning
figure — not a measured retry rate.

---

## 1. Underlying/index data (NIFTY, BANKNIFTY, India VIX spot — 1m + daily)

**Scope:** 3 spot instruments: NIFTY, BANKNIFTY, India VIX. India VIX is `CONDITIONAL`
per Deliverable C §10 — the pipeline is instrument-agnostic and could capture it with
zero schema change, but no evidence confirms `INDIAVIX` is actually in the subscribed/
backfill instrument set today. This category's math includes VIX on the assumption
that it would be added to the subscription list before backfill; if not, divide
instrument count by 3→2 and requests/volume by 2/3.

- **Max window/request:** 60 calendar days (`HistoricalDateChunker`, `SOURCE`) — the
  repo-enforced ceiling; Kite's own interval-specific range limit is `UNVERIFIED`
  per §0 above, but is irrelevant here since 60 days is already the binding
  constraint actually executed by this codebase.
- **Requests:**
  ```
  range          = 5 years = 1,825 calendar days
  chunks/instr.   = ceil(1825 / 60) = 31
  intervals       = 2 (1m, daily — ASSUMPTION, matching this category's stated scope)
  instruments     = 3 (NIFTY, BANKNIFTY, India VIX)
  base_requests   = 3 × 2 × 31 = 186
  + 15% retry buffer (ASSUMPTION) = 186 × 1.15 ≈ 214 requests
  ```
- **Rate limit used:** Kite default 3 req/s (`SOURCE`).
- **Duration:**
  ```
  wall_clock(default 3 req/s) = 214 / 3 ≈ 71.3 s
  wall_clock(max 10 req/s)    = 214 / 10 ≈ 21.4 s
  ```
- **Credential-expiration risk:** negligible — completes in ~1 minute, trivially
  within one Kite session before the 06:00 IST daily token expiry (`SOURCE`,
  `S1_PHASE_0_BASELINE.md:94`).
- **Classification of this estimate:** `INFERENCE` (arithmetic over `SOURCE` config
  + stated `ASSUMPTION`s). India VIX historical **subscription status itself**
  requires live verification — see `BLOCKED` test spec below.

**BLOCKED item requiring live credentials:**
`TEST SPEC B-F1`: With valid Kite credentials, call
`GET /instruments/historical/:instrument_token/day?from=2021-01-01&to=2021-01-02`
using the `instrument_token` for `NSE:INDIA VIX`, and separately confirm the token
appears in this deployment's `active_subscriptions` table. Record whether the call
returns non-empty candle data (confirms VIX is actually backfillable today, not just
architecturally capable).

---

## 2. Futures data (NIFTY/BANKNIFTY futures, expiry-specific contracts)

**Scope:** NIFTY and BANKNIFTY futures only (index futures; no single-stock futures
in this scope, consistent with this deliverable's focus on the two primary indices).
Per the options-spec PDF's documented expiry cadence (`options_spec_extracted.txt`
§1.2, `SOURCE-derived`), **index futures follow a monthly cadence** (near/mid/far
month contracts; there is no weekly-futures product on NSE, unlike NIFTY's weekly
*options*).

- **Expiry count over 5 years:**
  ```
  monthly expiries/index/5y = 12/yr × 5 = 60
  contracts (NIFTY + BANKNIFTY) = 60 × 2 = 120
  ```
- **Max window/request:** 60-day chunk (`SOURCE`); each contract's trading life is
  assumed ≈60 trading days (`ASSUMPTION`, Phase 1 Deliverable I), so each
  contract-interval needs exactly 1 chunk.
- **Requests:**
  ```
  intervals     = 2 (1m, daily — ASSUMPTION, matching Category 1's scope)
  base_requests = 120 contracts × 2 intervals × 1 chunk = 240
  + 15% retry buffer = 240 × 1.15 = 276 requests
  ```
- **Rate limit used:** Kite default 3 req/s (`SOURCE`).
- **Duration:**
  ```
  wall_clock(default 3 req/s) = 276 / 3 = 92 s
  wall_clock(max 10 req/s)    = 276 / 10 = 27.6 s
  ```
- **Credential-expiration risk:** negligible — well under 2 minutes, inside a
  single daily token session.
- **Classification:** `INFERENCE`.

**BLOCKED item:** `TEST SPEC B-F2`: With valid Kite credentials and a cached
instrument-master snapshot covering at least one expired NIFTY/BANKNIFTY futures
contract (per the official doc's note that expired `instrument_token`s are not
retrievable from the live instrument list — `OFFICIAL-DOC`,
`https://kite.trade/docs/connect/v3/historical/` "Continuous data" section — and
must be cached in advance), execute a 60-day chunk request for one expired monthly
contract and confirm candle data is returned using `continuous=1` for day-interval
continuity testing.

---

## 3. Exact-contract options data (per-strike, per-expiry, CE+PE)

**Scope — explicitly a bounded subset, not "all strikes ever listed":** the ATM
wing count of **10 strikes each side = 21 strikes × 2 option types = 42 contracts
per expiry** (`SOURCE`, `subscription.options.atm-wing-count: 10`), applied only to
NIFTY (weekly) and BANKNIFTY (monthly) expiries that occurred over the trailing 5
years. This is the same 42-contracts-per-expiry figure Phase 1 Deliverable I used
for its MEDIUM/HIGH scenarios, reused here rather than re-derived. It does **not**
cover every strike NSE ever listed for every expiry (which can number in the
hundreds per expiry for far-OTM strikes) — only the 21-strikes-each-type window
this platform's subscription config actually targets.

- **Expiry count over 5 years:**
  ```
  NIFTY weekly expiries (5y)    = 52/yr × 5 = 260
  BANKNIFTY monthly expiries(5y)= 12/yr × 5 = 60
  total expiries                = 320
  ```
- **Option instrument count:**
  ```
  NIFTY options     = 260 × 42 = 10,920
  BANKNIFTY options = 60  × 42 = 2,520
  TOTAL             = 13,440 option instruments
  ```
- **Max window/request:** 60-day chunk (`SOURCE`); option life (NIFTY weekly ≈5
  trading days, BANKNIFTY monthly ≈21 trading days — `ASSUMPTION`) is ≤ 60 days ⇒
  1 chunk/instrument/interval.
- **Requests:**
  ```
  intervals = 3 (1m, 5m, 15m — ASSUMPTION, reusing Phase 1 Deliverable I's
              MEDIUM/HIGH scenario interval set, since exact-contract option
              research typically needs finer granularity than the 1m+daily
              used for spot/futures above)
  NIFTY requests     = 10,920 × 3 × 1 chunk = 32,760
  BANKNIFTY requests = 2,520  × 3 × 1 chunk = 7,560
  base_requests      = 40,320
  + 15% retry buffer = 40,320 × 1.15 = 46,368 requests
  ```
- **Rate limit used:** Kite default 3 req/s (`SOURCE`) — Dhan is deactivated by
  operator policy (`SOURCE`), so all requests are modeled against Kite alone, per
  Phase 1 Deliverable I's stated scoping.
- **Duration:**
  ```
  wall_clock(default 3 req/s) = 46,368 / 3   ≈ 15,456 s ≈ 4.29 hours
  wall_clock(max   10 req/s)  = 46,368 / 10  ≈ 4,637 s  ≈ 1.29 hours
  ```
- **Credential-expiration risk:** **real risk at default config.** 4.29 hours
  exceeds a comfortable single intraday working window but is still well under 24
  hours, so it fits within one Kite token's daily validity (06:00 IST–next 06:00
  IST, `SOURCE`) **provided the job starts shortly after the daily token refresh**
  and is not paused/resumed across a 06:00 IST boundary. A job started late in the
  day, or interrupted and resumed the next calendar day, would hit a `403
  TokenException` mid-run (`OFFICIAL-DOC`,
  `https://kite.trade/docs/connect/v3/exceptions/`) and require re-authentication —
  this repo's `AuthSessionScheduler` (`SOURCE`, `S1_PHASE_0_BASELINE.md:94`) performs
  pre-market + 15-minute health checks rather than auto-refresh (a documented Kite
  platform limitation, not fixable by configuration), so a long-running backfill
  job must itself detect and resume after a token refresh, not assume a single
  token survives indefinitely.
- **Classification:** `INFERENCE`.

**BLOCKED item:** `TEST SPEC B-F3`: With valid Kite credentials, run the full
13,440-instrument × 3-interval backfill end-to-end at the default 3 req/s limiter
setting and record (a) actual wall-clock duration vs. the 4.29-hour estimate above,
(b) whether any `403 TokenException` occurs mid-run, (c) actual 429 rate-limit
rejection count if any (would indicate the 3 req/s configured ceiling is not fully
honored by Kite's live-side enforcement).

---

## 4. Rolling ATM options data (Dhan rollingoption-style)

**Status: `BLOCKED` — not executable today regardless of this section's math**,
for two independent reasons, both `SOURCE`-confirmed:
1. Dhan's historical provider is **implemented in code but deactivated by operator
   policy** ("DhanHQ must not be activated per mandate",
   `docs/S1_PROVIDER_CAPABILITY_MATRIX.md`).
2. The `/v2/charts/rollingoption` endpoint specifically has **zero references**
   anywhere in `src/main/java`/`src/test/java` — it is not implemented in this
   repository at all, independent of the activation question
   (`docs/DHAN_HISTORICAL_API_COVERAGE.md:131`).

The request-count model below is therefore a **hypothetical, for future planning
only** if both blockers were lifted (operator approval + new implementation work).

- **Request shape (`OFFICIAL-DOC`, Dhan's own OpenAPI spec):** one request per
  `(expiryCode, strike-band)` combination, where `expiryCode` ∈ {1=near, 2=next,
  3=far} (3 relative ordinals) and `strike` ∈ {`ATM`, `ATM±3~3`, `ATM±10~10`} (3
  ATM-relative bands; `ATM±10~10` is documented as index-near-expiry-only).
  Each such request returns a **time series** (not a single point), so unlike
  Category 3's one-chunk-per-exact-expiry model, one rolling request can cover a
  continuously-updating window without being re-issued per historical expiry date.
- **Requests, daily interval (no 90-day repo-side chunk cap applies to day data):**
  ```
  indices = 2 (NIFTY, BANKNIFTY)
  combos  = 3 expiryCode × 3 strike bands = 9 (ASSUMPTION: all 3 bands requested
            for both indices, though ATM±10~10 is documented index-near-expiry-only
            and may not apply to all 9 combos in practice)
  base_requests = 2 × 9 × 1 chunk(daily) = 18
  + 15% retry buffer = 18 × 1.15 ≈ 21 requests
  ```
- **Requests, if 1-minute granularity is also wanted (bounded by the repo's
  self-imposed, `UNVERIFIED`-as-Dhan-requirement 90-day intraday window,
  `MAX_INTRADAY_REQUEST`):**
  ```
  chunks/combo = ceil(1,825 days / 90) = 21
  base_requests = 2 × 9 × 21 = 378
  + 15% retry buffer = 378 × 1.15 ≈ 435 requests
  ```
- **Comparison:** 21–435 requests vs. Category 3's 46,368 — this confirms the
  task's expectation of "much smaller request count," because rolling-ATM requests
  are ordinal/band-scoped time series, not one-request-per-exact-historical-expiry.
- **Rate limit:** Dhan's validated range is 0–5 req/s, **default 0 (disabled)**
  (`SOURCE`) — the rate limiter itself is configured off, consistent with the
  provider being deactivated; no wall-clock duration is computed because the
  category cannot execute at all today.
- **Credential-expiration risk:** not assessable — Dhan's auth/session-expiry
  behavior was not investigated in this pass (out of scope: the category is
  blocked upstream of needing credentials).
- **Classification:** request-count math is `INFERENCE` from `OFFICIAL-DOC`
  (Dhan's spec); overall category status is `SOURCE`-confirmed `BLOCKED`.

**BLOCKED item:** `TEST SPEC B-F4`: (1) Obtain explicit platform-owner approval to
activate Dhan per the open Phase 1 closure-report input #2
(`docs/PHASE_1_CLOSURE_REPORT.md` §9); (2) implement a `DhanRollingOptionClient`
analogous to the existing `DhanHistoricalClient`; (3) with Dhan sandbox/production
credentials, call `/v2/charts/rollingoption` for `expiryCode=1, strike=ATM` on
NIFTY and confirm the response's disclosed concrete strike values and time-series
length match this section's assumptions before relying on the 18/378-request math
above for a real plan.

---

## 5. Option-chain snapshots (alternative provider)

**Status: `NOT_SUPPORTED` — no number is estimated**, per Deliverable C's finding
(`docs/DHAN_HISTORICAL_API_COVERAGE.md:133`, reproduced in §0 above): no endpoint
across the providers investigated (Kite historical candle API, Dhan's
`historical`/`intraday`/`rollingoption` chart endpoints) returns a **complete,
all-strikes, both-CE/PE, point-in-time option-chain snapshot**. Kite's historical
API is a per-instrument-token candle series, not a chain-snapshot API at all; Dhan's
`rollingoption` returns a band-limited rolling time series for one ordinal/band
combination, never a full chain. Estimating a request count or duration for a
capability that does not exist in any investigated provider would fabricate a
number with no basis — this category is recorded as externally-dependent and
unestimated, consistent with the task's explicit instruction not to invent a figure
for a `NOT_SUPPORTED` capability.

**BLOCKED item (external dependency, not a credentials gap):** `TEST SPEC B-F5`:
If a new data vendor offering point-in-time full option-chain snapshots is
identified in the future (e.g., a specialized options-data vendor, not Kite/Dhan/
Angel), re-run this feasibility section against that vendor's actual documented
rate limits and response shape. No such vendor integration exists in this
repository today, so no spec beyond "identify and onboard a vendor" can be written.

---

## 6. Microstructure data (bid/ask, depth, trade-level, order-flow)

**Status: not backfillable historically — no 5-year backfill number is computed,
only a going-forward daily accumulation rate**, per Deliverable D's finding
(`docs/HISTORICAL_TARGET_ARCHITECTURE.md`, reproduced in §0 above) and Deliverable
C §14/§15/§17: bid/ask and 5-level depth exist **only on live ticks**
(`market_ticks.market_depth` JSONB); `HistoricalCandleRecord`/`market_candles_1m`
store OHLCV+OI only. There is no historical source to backfill from — this is a
structural gap in what Kite/Dhan's historical REST APIs return (candles only), not
a configuration or credentials limitation.

**Going-forward accumulation rate (from live archival, were it started today):**
```
monitored universe        = 100 instruments (ASSUMPTION — sized to roughly the
                             ATM-wing-scope near-month option universe for NIFTY +
                             BANKNIFTY plus spot/futures, not the full 13,440-
                             instrument 5-year option population from §3, since a
                             live full-mode subscription set is necessarily the
                             currently-live/near-month chain, not every historical
                             expiry at once)
avg full-mode tick rate   = ~1 tick/sec/instrument during the continuous session
                             (ASSUMPTION — no repository config or official doc
                             establishes a tick-arrival rate; this is a planning
                             estimate, not a measured figure)
session length             = 375 min/day = 22,500 s/day (ASSUMPTION, Phase 1 Deliverable I)
ticks/day                  = 100 × 22,500 = 2,250,000 ticks/day
bytes/tick, raw JSON       = ~200 B (ASSUMPTION — larger than a candle's ~100 B
                             because each full-mode tick carries a 5-level
                             bid/ask depth array, not just OHLCV)
bytes/tick, Parquet        = ~50 B (ASSUMPTION, columnar/compressed analog of the
                             200 B raw figure, same 4:1 ratio Phase 1 used for candles)
raw volume/day             = 2,250,000 × 200 B ≈ 450 MB/day
parquet volume/day         = 2,250,000 × 50 B  ≈ 112.5 MB/day
```
This is explicitly a **going-forward projection starting from whenever live
capture begins**, not a 5-year historical backfill — there is no provider API that
can be called today to retrieve bid/ask or depth as it existed at any point in the
past.

**BLOCKED item:** `TEST SPEC B-F6`: With a live Kite connection, subscribe to a
representative ~100-instrument universe in full mode for one full trading session
and measure (a) actual ticks/instrument/day, (b) actual average serialized
tick size, to replace the two `ASSUMPTION` rows above with `TEST-RESULT` values.

---

## 7. Reference data (calendars, instrument master, lot sizes, dividends, risk-free rate)

**Scope:** low-frequency or one-time reference datasets, not rate-limiter-bound.

- **Exchange holiday calendar / special sessions** — `exchange_holidays` /
  `special_trading_sessions` tables (`SOURCE`, `V1__initial_schema.sql`,
  `V4__auth_subscriptions_and_calendar.sql`). This is a **maintained reference
  table, not a live API** (`SOURCE`, Deliverable C §13) — it is loaded/updated
  from NSE/BSE circulars, typically **once per year** as the next year's calendar
  is published. Over 5 years: **≈5 load events**, each a manual/periodic data
  entry, not an API-rate-limited call. No meaningful "requests" or "duration" to
  model; this is editorial reference-data maintenance.
- **Instrument master** — Kite's `/instruments` endpoint returns the **entire**
  current instrument list across all exchanges in a single call (`OFFICIAL-DOC`,
  referenced from `docs/HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §9 and the Kite
  historical doc's "Continuous data" note). **1 request** retrieves a live
  snapshot. **Important limitation (`OFFICIAL-DOC`):** "The instrument master API
  only returns `instrument_token`s for contracts that are live. It is not possible
  to retrieve `instrument_token`s for expired contracts from the API, unless you
  regularly download and cache them" — meaning **true 5-year historical
  instrument-master reconstruction is not retroactively possible via the API at
  all**; it depends entirely on whether this deployment's
  `instrument_master_versions` table (`SOURCE`, `V3__instrument_master.sql`) was
  actually being snapshotted daily/periodically throughout the past 5 years. This
  is an `INFERENCE`-level caveat, not a number to estimate — if historical
  snapshots were not captured as they occurred, that portion of "reference data
  backfill" is **impossible**, not merely rate-limited.
- **Lot sizes, tick sizes, strike intervals** — derivable from the same
  instrument-master response (no separate request); also independently
  `VERIFIED (official-documentation, as cited in PDF)` per Deliverable C's
  treatment of NSE circulars `[NSE-1]`–`[NSE-3]`.
- **Dividends / ex-dividend dates, risk-free rate** — both `NOT_SUPPORTED` per
  Deliverable C §11/§12 (`SOURCE`: no corporate-actions or RBI/FBIL/T-bill
  ingestion exists anywhere in the Flyway migrations or data dictionary inspected).
  **No request count is estimated for these two sub-items** — they require an
  entirely new, non-broker data source (e.g., RBI/FBIL/a corporate-actions
  vendor), not a Kite/Dhan API call, and no such integration exists today.

**Feasible, executable portion total:**
```
base_requests = ~5 (yearly calendar loads) + 1 (one instrument-master pull) ≈ 6
+ 15% retry buffer ≈ 7 requests
wall_clock ≈ a few seconds — not rate-limiter-bound at all
```

**BLOCKED items:**
`TEST SPEC B-F7a`: With live Kite credentials, call `GET /instruments` once and
confirm response size/shape matches this section's "single call returns full
corpus" assumption.
`TEST SPEC B-F7b`: Audit whether `instrument_master_versions` has been populated
continuously over the past 5 years (a local database query, not a live-credential
test) to determine whether historical reference-data reconstruction is actually
possible or already permanently lost for any gap periods.

---

## 8. Cross-category summary and total 5-year duration

| Category | Status | Requests (incl. +15%) | Duration @ 3 req/s (default) | Duration @ 10 req/s (max config) |
|---|---|---|---|---|
| 1. Underlying/index | Feasible | 214 | 71.3 s | 21.4 s |
| 2. Futures | Feasible | 276 | 92 s | 27.6 s |
| 3. Exact-contract options | Feasible | 46,368 | ≈4.29 hours | ≈1.29 hours |
| 4. Rolling ATM options | `BLOCKED` (policy + unimplemented) | 21–435 (hypothetical) | N/A — cannot execute | N/A |
| 5. Option-chain snapshots | `NOT_SUPPORTED` | not estimated | N/A | N/A |
| 6. Microstructure | Not backfillable; going-forward only | N/A (daily rate: 2.25M ticks/day) | N/A — not a backfill | N/A |
| 7. Reference data | Feasible | ≈7 | few seconds | few seconds |

**Total requests across feasible categories (1, 2, 3, 7)** = 214 + 276 + 46,368 + 7
= **46,865 requests**, all bound by the **same single global Kite token-bucket
rate limiter** (`SOURCE` — `maxConcurrentRequests=2` cannot raise throughput past
the per-second ceiling, per Phase 1 Deliverable I §7's finding that this ceiling
"cannot be worked around by adding more worker threads or concurrent consumers").

```
TOTAL wall_clock (default 3 req/s) = 46,865 / 3  ≈ 15,622 s ≈ 4.34 hours
TOTAL wall_clock (max   10 req/s)  = 46,865 / 10 ≈ 4,687 s  ≈ 1.30 hours
```

**This total excludes:** Category 4 (blocked — cannot execute regardless of its
hypothetical 21–435 requests), Category 5 (not supported — no number exists to
include), and Category 6 (not a backfill quantity — a going-forward daily rate,
incommensurable with a "total duration").

**Credential-expiration risk across the full feasible total:** ≈4.34 hours (default
config) fits comfortably inside one Kite daily token lifetime (06:00 IST expiry,
`SOURCE`) if the run starts shortly after the daily refresh. The dominant
individual-category risk is Category 3 alone (4.29 of the 4.34 hours) — see its
own risk note above regarding job start-time and resume-after-midnight handling.

**Classification of this summary:** `INFERENCE` (arithmetic sum over the
per-category `INFERENCE`/`SOURCE` figures above). No portion of this total is a
`TEST-RESULT` — see §9 below for the consolidated `BLOCKED` test specs that would
be needed to convert it to one.

---

## 9. Consolidated BLOCKED test specs (require live credentials or new integration work)

| ID | Spec | Blocked by |
|---|---|---|
| B-F1 | Confirm India VIX historical backfill actually returns data and is in `active_subscriptions` | No Kite credentials |
| B-F2 | Confirm expired-futures-contract candle retrieval via cached token + `continuous=1` | No Kite credentials |
| B-F3 | Run full 13,440-instrument × 3-interval options backfill; measure actual duration, 403/429 occurrences | No Kite credentials |
| B-F4 | Activate Dhan (needs operator approval) + implement `DhanRollingOptionClient` + verify against sandbox | Operator policy + unimplemented feature + no Dhan credentials |
| B-F5 | Identify/onboard an option-chain-snapshot vendor, then re-run this analysis | No such vendor integration exists |
| B-F6 | Measure real full-mode tick arrival rate/size for ~100 instruments over one session | No Kite credentials |
| B-F7a | Confirm `/instruments` single-call response shape | No Kite credentials |
| B-F7b | Audit `instrument_master_versions` historical population continuity | Local DB query — **not** credential-blocked, can be done without live API access |

All items except B-F7b are `BLOCKED BY EXTERNAL DEPENDENCY` (no live Kite/Dhan/
Angel credentials in this environment), consistent with the pre-existing finding in
`docs/S1_PHASE_6_HISTORICAL_INGESTION.md` and Phase 1's closure report §3.
