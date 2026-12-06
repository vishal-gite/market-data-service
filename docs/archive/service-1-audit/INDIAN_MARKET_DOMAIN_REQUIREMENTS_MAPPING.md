# Indian Market Domain Requirements Mapping — Service 1

**Scope**: Read-only audit of what Service 1 (`vishalsgite/market-data-service`) actually
implements against Indian equity/derivatives market-data domain requirements, cross-checked
against `options_spec_extracted.txt` (29-page "Indian Options Pricing, Analytics & Strategy
Engine" technical reference) and the prior Phase-1/Phase-remediation docs
(`docs\HISTORICAL_ARCHITECTURE_DECISIONS.md`, `docs\HISTORICAL_DATA_REQUIREMENTS_MATRIX.md`).
NSE/BSE direct exchange feeds are out of scope for Service 1 by design — only broker
(Kite/Dhan/Angel One)-derived data is in scope. No source files were modified to produce
this document.

Evidence labels used: `VERIFIED_IN_SOURCE`, `DOCUMENTED_NOT_LIVE_VERIFIED`, `TEST_VERIFIED`,
`BLOCKED`, `INFERRED`, `RECOMMENDED`, and (carried over from the historical matrix where a
direct re-check was not repeated) `MISSING`.

---

## 1. Market structure — trading sessions, pre-open/regular/closing handling

### 1.1 Session-state model — `VERIFIED_IN_SOURCE`

`com.marketdata.calendar.model.MarketSessionState` (`src/main/java/com/marketdata/calendar/model/MarketSessionState.java`)
defines six explicit states, each carrying `liveFeedAllowed`/`orderExecutionAllowed` flags:
`CLOSED`, `PRE_OPEN` (09:00–09:08, order collection/price discovery), `PRE_OPEN_BUFFER`
(09:08–09:15, matching/silent period), `REGULAR_TRADING` (09:15–15:30), `POST_CLOSE`
(15:30–16:00), `SPECIAL_SESSION` (Muhurat/DR drills). **Pre-open IS distinguished from
regular trading** — this is a genuine, correctly modelled Indian-market-specific mechanic
(the PDF does not even go into this level of session granularity; this is a Service-1-only
refinement).

`com.marketdata.calendar.resolver.MarketSessionResolver.resolveCurrentState(ZonedDateTime, MarketSegment)`
(`src/main/java/com/marketdata/calendar/resolver/MarketSessionResolver.java`) converts any
input timestamp to IST (`ZoneId.of("Asia/Kolkata")`) and walks: special-session override →
standard `MarketTimingConfig` (pre-open-start, pre-open-end, trading-start, trading-end,
post-close-end) → session-state enum. `MarketTimingConfig.defaultNseFno()` hardcodes
09:00/09:15/09:15/15:30/16:00 and `defaultNseEquity()` hardcodes 09:00/09:08/09:15/15:30/16:00
(`src/main/java/com/marketdata/calendar/model/MarketTimingConfig.java`) — **standard
session boundary times are Java constants, not a database-configurable table.** This matches
and resolves the historical matrix §13's `UNVERIFIED` item: standard session hours ARE
hard-coded in `MarketTimingConfig`/`MarketSessionResolver`, not stored as queryable data. A
future change to standard trading hours (which has in fact happened historically on NSE)
would require a code deployment, not a data update.

### 1.2 Holiday-source mechanism — `VERIFIED_IN_SOURCE`, with a significant accuracy gap

- **Storage**: `exchange_holidays` (`holiday_date` PK, `description`, `affected_segments TEXT[]`,
  `is_clearing_only`) and `special_trading_sessions` (`session_date` PK, `pre_open_start`,
  `trading_start`, `trading_end`, `reason`, `affected_segments`) — both in
  `V1__initial_schema.sql`, with `pre_open_start`/`reason` made nullable in
  `V4__auth_subscriptions_and_calendar.sql`. Reads go through
  `JdbcTradingCalendarRepository`/`TradingCalendarRepository`.
- **Source mechanism**: **not a live exchange API.** `ExchangeHolidayProvider` is an interface
  with a single implementation, `NseHolidayProvider`
  (`src/main/java/com/marketdata/calendar/provider/NseHolidayProvider.java`), whose
  `fetchOfficialHolidays(int year)` **hard-codes exactly four fixed-date holidays per year**:
  Republic Day (Jan 26), Independence Day (Aug 15), Mahatma Gandhi Jayanti (Oct 2), and
  Christmas (Dec 25). `fetchSpecialSessions(int year)` hard-codes one example Diwali Muhurat
  session (Nov 1, 18:15–19:15). This is synced into the DB daily at 00:01 IST by
  `HolidaySyncScheduler.runMidnightCalendarSync()` (`@Scheduled(cron = "0 1 0 * * *",
  zone = "Asia/Kolkata")`) calling `TradingCalendarService.syncAnnualHolidays(year)`.
- **Gap, stated plainly**: the NSE trading calendar actually has **~14–15 holidays per year**
  (Mahashivratri, Holi, Id-Ul-Fitr, Ram Navami, Mahavir Jayanti, Good Friday,
  Dr. Ambedkar Jayanti, Maharashtra Day, Ganesh Chaturthi, Dussehra, Diwali Laxmi Pujan,
  Diwali-Balipratipada, Gurunanak Jayanti, in addition to the 4 found) — all lunar/variable-date
  holidays are entirely absent from `NseHolidayProvider`. The PDF (§6.3) explicitly requires
  "an exact NSE/BSE holiday calendar" to compute effective trading-minute time-to-expiry
  (`T_eff`); as implemented, Service 1's holiday calendar would misclassify roughly 10 trading
  days a year as trading days when they are actually holidays — a direct, material correctness
  risk for any consumer (S2) using this calendar for Theta/variance-time calculations.
  **Classification: `VERIFIED_IN_SOURCE` that a holiday-calendar mechanism exists and is
  wired/scheduled; `MISSING`/gap that it is accurate or complete.** No evidence of an
  NSE/BSE holiday API integration anywhere in the codebase (`ExchangeHolidayProvider` has no
  other implementation).

### 1.3 Pre-open vs. regular session data distinguished at the tick/candle level — `UNVERIFIED` (partial)

`MarketSessionResolver` distinguishes pre-open from regular trading as a *session-state*
concept (for subscription/market-state purposes, published via
`MarketStateEventPublisher`/`MarketStateTransitionEvent` and
`MarketStateTransitionScheduler`), but no evidence was found that an ingested
`NormalizedTick`/`CandleBar` row is itself *tagged* with which session it was captured in
(no `sessionState`/`isPreOpen` column found on `market_ticks`/`market_candles_1m` in any
migration). Consumers wanting to exclude pre-open auction prices from an OHLC series would
need to join against the session-state timeline separately.

---

## 2. Derivatives and contracts

### 2.1 Supported instrument types — `VERIFIED_IN_SOURCE`

`com.marketdata.instrument.model.InstrumentType` and `derivative_contracts.contract_type`/
`exchange_instruments.instrument_type` (`V1__initial_schema.sql`, `V3__instrument_master.sql`)
model index/stock options and futures generically (OPTIDX/OPTSTK/FUTIDX/FUTSTK-style
classification is read from the broker instrument master, not separately hand-coded per
index). Benchmark indices NIFTY 50, NIFTY BANK, NIFTY FIN SERVICE, and INDIA VIX have
dedicated Kite-token constants in `com.marketdata.common.constants.ExchangeConstants`
(`TOKEN_NIFTY_50=256265`, `TOKEN_NIFTY_BANK=260105`, `TOKEN_FIN_NIFTY=257801`,
`TOKEN_INDIA_VIX=264969`). Three brokers have an `InstrumentProvider` implementation:
`KiteInstrumentProvider`, `DhanInstrumentProvider`, `AngelOneInstrumentProvider`
(`src/main/java/com/marketdata/instrument/provider/`).

### 2.2 Expiry-cycle handling — weekly vs. monthly — **config-driven for selection, NOT a stored classification**

- `DerivativeExpiryResolver.resolveMonthlyExpiry(year, month, segment)`
  (`src/main/java/com/marketdata/calendar/resolver/DerivativeExpiryResolver.java`)
  computes the **last Thursday** of a month, then rolls back to the previous trading day via
  `resolveActualExpiryDate`/`TradingDayCalculator` if that date is a holiday. **This is stale
  relative to the PDF/regulatory reality it is being compared against**: PDF §9.1/§1.2 and
  NSE Circular `[NSE-2]` (NSE/FAOP/68747, dated June 25 2025) state NSE **moved all index and
  stock expiries to Tuesday**; BSE SENSEX remains Thursday. `DerivativeExpiryResolver`
  hard-codes `DayOfWeek.THURSDAY` unconditionally for `resolveMonthlyExpiry`, with no
  Tuesday/Thursday branch by exchange — **this is itself a domain-accuracy gap**: the
  resolver's hard-coded expiry-day assumption does not match the regulatory fact the PDF cites
  as authoritative for NSE contracts post-June-2025. Classification: `VERIFIED_IN_SOURCE` that
  an expiry-day *resolution* mechanism exists and holiday-rolls-back; `MISSING`/gap that it
  reflects the current NSE Tuesday-expiry rule for NSE-segment contracts.
- **Weekly vs. monthly/quarterly/half-yearly tag**: confirmed **absent** — no column on
  `derivative_contracts`/`exchange_instruments`/`canonical_instruments` tags a contract's
  expiry-cycle classification (per `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §7, re-confirmed
  here by inspecting all Flyway migrations: no `expiry_cycle`/`cycle_type` column anywhere).
  `DynamicAtmOptionStrategy.addUnderlyingTargets`
  (`src/main/java/com/marketdata/subscription/strategy/DynamicAtmOptionStrategy.java`)
  simply picks the **soonest available expiry ≥ today** from
  `instrumentResolver.getAvailableExpiries(underlying)` — it has no concept of "the weekly
  expiry" vs. "the monthly expiry" as distinct selectable targets; a consumer needing to
  distinguish them must re-derive the classification itself by comparing a contract's
  `expiry_date` against the full set of expiries for that underlying. **`MISSING`**
  (`RECOMMENDED` per the PDF's own §1.2 cycle description).

### 2.3 Strike-interval logic — **not a generation/validation rule, only emergent per-contract strikes**

No code was found that implements or validates the PDF §9.1 strike-generation rules (NIFTY
50-pt/100-pt/500-pt; BANKNIFTY 100-pt/500-pt; SENSEX 100-pt/200-pt/500-pt; single-stock
step-function ₹2.50–₹100). `derivative_contracts.strike_price` (`V3__instrument_master.sql`)
stores whatever strikes the broker instrument master happens to list; there is no
"expected strike interval for this underlying at this spot level" rule engine, so Service 1
cannot itself answer "is this option chain missing a strike" — it can only report what the
instrument master already contains. **`MISSING`** (consistent with historical matrix §18).

### 2.4 Lot-size handling — per-contract, versioned, but **not change-event-aware**

- `derivative_contracts.lot_size INTEGER NOT NULL DEFAULT 1` and
  `exchange_instruments.lot_size INT NOT NULL DEFAULT 1` (`V1`, `V3`) store lot size as a
  plain per-contract-row attribute; `canonical_instruments.lot_size INTEGER NOT NULL`
  (`V11__canonical_instrument_mapping.sql`) carries the same value in the canonical model,
  with a `ck_canonical_lot_size CHECK (lot_size > 0)` constraint.
- `InstrumentMasterServiceImpl.syncMasterDaily()`
  (`src/main/java/com/marketdata/instrument/service/InstrumentMasterServiceImpl.java`)
  creates a **brand-new `instrument_master_versions` row and a full new snapshot of
  `exchange_instruments`/`derivative_contracts` every run** (scheduled daily 08:00 IST by
  `InstrumentMasterScheduler`, `@Scheduled(cron = "0 0 8 * * MON-FRI")`) — it does not diff
  the new master against the previous version to detect a lot-size change on an existing,
  still-live contract (the exact real-world NSE behavior the task calls out: e.g. the
  NSE/FAOP/70616 mid-life lot-size revisions). A lot-size change is captured **passively**
  (the new version's row for that `instrument_token` simply has a different `lot_size` value)
  but there is no explicit "lot size changed for an active contract" detection, event, or
  alert — a consumer must independently diff two `instrument_master_versions` snapshots to
  notice. `InstrumentVersionManager`
  (`src/main/java/com/marketdata/instrument/service/InstrumentVersionManager.java`) is an
  **empty stub class** (`public class InstrumentVersionManager { }`, no fields/methods) —
  despite its name, it performs no version-comparison logic today.
- **Classification**: `VERIFIED_IN_SOURCE` — lot size is tracked per contract/version and is
  therefore implicitly correct per daily snapshot; `MISSING` — there is no explicit,
  queryable "lot-size change event/history" distinct from re-deriving it from raw version
  history, and the historical matrix's own note (§18, lot-size effective-dating) is confirmed
  accurate: lot-size history must be reconstructed from `instrument_master_versions`, there is
  no dedicated effective-dating column.

---

## 3. Contract listing / expiry lifecycle

### 3.1 Scheduled instrument-master refresh — `VERIFIED_IN_SOURCE`

`com.marketdata.instrument.scheduler.InstrumentMasterScheduler.scheduleDailyMasterDownload()`
runs `@Scheduled(cron = "0 0 8 * * MON-FRI", zone = "Asia/Kolkata")`, calling
`InstrumentMasterService.syncMasterDaily()`. On startup,
`InstrumentMasterServiceImpl.initializeCacheOnStartup()` (`@PostConstruct`) loads the most
recent active version from the DB, or triggers a cold `syncMasterDaily()` if none exists.
Each run downloads the full broker instrument master (`InstrumentProvider.downloadInstrumentsStream()`),
parses it (`InstrumentParser`/`StreamingCsvInstrumentParser`), validates it
(`InstrumentValidator.validateMasterOrThrow`), and persists a brand-new
`instrument_master_versions` row plus a full new `exchange_instruments`/`derivative_contracts`
snapshot — i.e. **newly-listed contracts are learned the next time the daily 08:00 IST job
runs** (broker masters are typically published ~07:30–08:00 IST, per the scheduler's own
comment).

### 3.2 Already-expired contracts — `VERIFIED_IN_SOURCE` (passive, not explicit)

Expired contracts simply stop appearing in the broker's next instrument-master file and
therefore are not re-inserted into the next version's `exchange_instruments`/
`derivative_contracts` snapshot — there is no explicit "mark this contract EXPIRED" status
transition performed by Service 1 itself for `exchange_instruments`/`derivative_contracts`
rows (no `is_active`/status flip found triggered by expiry-date-has-passed logic; `is_active`
on `exchange_instruments` is set at ingestion time only). The **canonical-instrument** layer
is the one place an explicit lifecycle status exists:
`canonical_instruments.status` (`ACTIVE`/`INACTIVE`/`DELISTED`, `V11`) — but no scheduled job
was found that walks `canonical_instruments` and flips a contract's status to `DELISTED`
once its `expiry_date` (or `contract_valid_to`) has passed; `CanonicalInstrumentMappingServiceImpl`
only ever creates/updates rows via explicit `registerMapping` calls, never via a
time-based sweep. **Classification: `MISSING`** — no scheduled expiry-status sweep exists at
either the instrument-master or canonical-instrument layer; "is this contract still live"
must be inferred by a consumer from "is it present in the latest active
`instrument_master_versions` snapshot," not read off a status field maintained by Service 1.

---

## 4. Market data semantics

| Field | Verdict | Evidence |
|---|---|---|
| LTP | `VERIFIED_IN_SOURCE` | `market_ticks.last_price NUMERIC(12,4) NOT NULL` (V1); `NormalizedTick.lastPrice` |
| OHLC (1m/5m/15m) | `VERIFIED_IN_SOURCE` | `market_candles_1m` (V1), widened to `NUMERIC(18,6)` in `V2__market_candles.sql`; `timeframe` column added in V1/V2 for multi-timeframe support |
| Daily candles | `DOCUMENTED_NOT_LIVE_VERIFIED` | Historical backfill pipeline (`docs/S1_PHASE_6_HISTORICAL_INGESTION.md`) produces candle intervals including daily via `TimeFrame`; live credential exercise is `BLOCKED` in this environment |
| Volume | `VERIFIED_IN_SOURCE` | `market_candles_1m.volume BIGINT NOT NULL`; `market_ticks.volume_traded` |
| Open Interest (OI) | `VERIFIED_IN_SOURCE`, tracked distinctly from volume | `market_candles_1m.open_interest BIGINT` is a **separate nullable column** from `volume` (`ALTER COLUMN open_interest DROP NOT NULL` in `V3__instrument_master.sql`, specifically to let non-F&O rows carry `NULL` while F&O rows carry a real OI snapshot); `market_ticks.open_interest`/`open_interest_day_high`/`open_interest_day_low` (V1) are likewise distinct tick fields. OI is a point-in-time snapshot, not a flow — ΔOI is not itself stored (consumer must diff consecutive candles), consistent with `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §3/§5. |
| Bid/ask | `VERIFIED_IN_SOURCE`, live-tick only | `NormalizedTick.marketDepth` → `OrderBookDepth.bids[0]`/`asks[0]`; no historical bid/ask time series (candles carry OHLCV+OI only, never depth) |
| Market depth | `VERIFIED_IN_SOURCE` — **fixed 5-level, confirmed in the binary parser** | `KiteBinaryPacketDecoder.parseMarketDepth` (`src/main/java/com/marketdata/ingestion/parser/KiteBinaryPacketDecoder.java`) hard-allocates `RawDepthLevel[5]` for bids and `RawDepthLevel[5]` for asks, reading exactly 5×12 bytes (qty/price/orders+padding) per side — this is the Kite "Full Mode" 184/188-byte packet layout, matching the PDF's own description (§6.1 Component 1: "Binary 184-byte Kite Full Mode packets... Top-5 Bid/Ask"). The decoder's own Javadoc documents the full byte-offset layout (bytes 64–183 = "10 Market Depth entries (5 Bids, 5 Asks) × 12 bytes"). |
| Candles (synthetic/gap-filled) | `VERIFIED_IN_SOURCE` | `market_candles_1m.is_synthetic BOOLEAN NOT NULL DEFAULT FALSE` (V1/V2) distinguishes real vs. gap-filled bars; `is_closed` distinguishes partial vs. final |
| Corporate actions (dividends, bonus, splits, rights) | **`MISSING`** | Full-repository grep for `dividend`/`corporate action`/`bonus`/`split`/`ex-date` across `src/main/java` found **zero** actual corporate-action handling code — the handful of incidental matches are unrelated (string-split utility methods, test file names). No migration table, no model field, no scheduled job. This confirms the task's expectation: corporate-action handling is entirely absent, consistent with `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §12's `NOT_SUPPORTED` classification for dividend yield/ex-dividend data. |
| Settlement type (cash vs. physical) | **`MISSING`** | Grep across all Flyway migrations and `src/main/java` for `settlement_type`/`settlementType` found zero matches — no schema field exists; a consumer must hard-code "OPTIDX ⇒ cash, OPTSTK ⇒ physical" externally. Confirms `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §18. |

---

## 5. Explicit separation — implemented vs. generic domain knowledge not yet reflected

**`VERIFIED_IN_SOURCE` (Service 1 genuinely implements this today):**
- Session-state model with pre-open/pre-open-buffer/regular/post-close/special-session
  distinction (§1.1).
- A holiday-calendar *mechanism* (table + scheduled sync + trading-day calculator), albeit
  materially incomplete (§1.2).
- Provider-agnostic canonical instrument identity (V11) wired into the Kafka partition key
  on both Java and Rust sides (already confirmed live in
  `docs\HISTORICAL_ARCHITECTURE_DECISIONS.md` §1.2 — not re-litigated here).
  See `CONTRACT_IDENTITY_AND_REFERENCE_DATA_AUDIT.md` for the full identity-model treatment.
  **No new evidence contradicts that prior decision.**
  **INDIA VIX is a confirmed default member of the live-subscribed universe** — a refinement
  over the historical matrix's `CONDITIONAL` classification: `SelectionProperties.Universe`
  (`src/main/java/com/marketdata/subscription/selection/SelectionProperties.java`) defaults
  `benchmarkSymbols` to `["NIFTY 50", "NIFTY BANK", "INDIA VIX"]`, and
  `BenchmarkIndexStrategy` (always `isEnabled() == true`) resolves each of those symbols to
  an NSE `INDEX`-type instrument and subscribes it at `CRITICAL_SPOT` priority / `T0_CORE`
  tier (`src/main/java/com/marketdata/subscription/strategy/BenchmarkIndexStrategy.java`).
  `MarketContextProvider`
  (`src/main/java/com/marketdata/subscription/selection/MarketContextProvider.java`) actively
  consumes India VIX ticks (filtering on `ExchangeConstants.TOKEN_INDIA_VIX`) to drive
  `MarketRegime` (low/high-VIX hysteresis thresholds in `SelectionProperties.Regime`) used by
  the adaptive subscription-selection engine. **Upgrade from the historical matrix's §10
  `CONDITIONAL` ("no evidence confirming INDIAVIX is actually subscribed") to
  `VERIFIED_IN_SOURCE`: it is part of the default universe and actively wired into regime
  detection, not merely pipeline-capable.**
- Daily automated instrument-master refresh (§3.1).
- Fixed 5-level Kite "Full Mode" depth, per-side, confirmed at the binary-parser level (§4).
- OI tracked as a distinct, nullable column from volume (§4).

**`MISSING` (confirmed absent, not merely undocumented):**
- Weekly vs. monthly/quarterly/half-yearly expiry-cycle classification as a stored/queryable
  field (§2.2).
- Strike-interval generation/validation rule engine (§2.3).
- Explicit lot-size-change detection/event (only passive, version-diffable) (§2.4).
- Explicit expired-contract status sweep (passive only, inferred from absence in the latest
  master snapshot) (§3.2).
- Corporate-action handling of any kind (§4).
- Settlement-type (cash/physical) schema field (§4).
- Accurate/complete NSE holiday calendar (only 4 of ~14-15 annual holidays hard-coded) (§1.2).
- NSE's post-June-2025 Tuesday-expiry rule is not reflected in `DerivativeExpiryResolver`,
  which hard-codes Thursday unconditionally (§2.2) — this is a genuine regression/gap
  relative to the PDF's own cited regulatory fact (`[NSE-2]`).

**`RECOMMENDED` (PDF identifies a genuine requirement Service 1 does not yet capture):**
- Expiry-cycle tag field, so S2 does not need to re-derive weekly-vs-monthly classification
  per underlying per query (PDF §1.2).
- A lot-size-change event/notification distinct from silent version-diffing, given PDF §9.1's
  explicit citation of periodic SEBI/NSE lot-size revision circulars.

---

## 6. PDF-derived requirements not yet covered — field-by-field classification

This section cross-checks every data requirement explicitly named in
`options_spec_extracted.txt` against Service 1 source, independent of (but consistent with)
`HISTORICAL_DATA_REQUIREMENTS_MATRIX.md`'s more granular field tables, which remain the
authoritative per-field reference; this table summarizes at the requirement level for
convenience.

| PDF requirement | PDF section | Classification | Evidence |
|---|---|---|---|
| India VIX (index LTP) | §4.2, §8.2 | `VERIFIED_IN_SOURCE` | §5 above — default-subscribed, regime-wired |
| India VIX computation *inputs* (full NIFTY OTM chain bid/ask, for independent VIX recomputation) | §4.2 | `RECOMMENDED` | Depends on full-chain bid/ask coverage, which is a subscription-breadth/operational question, not a schema gap — same per-contract bid/ask fields as any option (§14 of the historical matrix) |
| Risk-free rate (91-day T-bill / MIBOR-OIS) | §2.1, §6.1 Component 2 | `NOT_SUPPORTED_BY_CURRENT_PROVIDER` | Neither Kite nor Dhan nor Angel One exposes an RBI/FBIL/T-bill feed; no ingestion path of any kind exists (`InstrumentProvider` implementations are all market-data-only). Confirmed via grep: no RBI/FBIL/T-bill/MIBOR reference in any source file. |
| Dividend yield / ex-dividend dates | §1.5, §2.1, §2.4, §12 | `NOT_SUPPORTED_BY_CURRENT_PROVIDER` | No corporate-actions feed exists for any provider; confirmed `MISSING` per §4 above |
| Strike/expiry five-tuple descriptor | §1.2 | `VERIFIED_IN_SOURCE` | `derivative_contracts` (underlying, expiry_date, strike_price, option_type) + `contract_type`; `canonical_instruments` is a superset eight-component key (see Deliverable F) |
| Lot size (NIFTY 65 / BANKNIFTY 30 / FINNIFTY 60 / MIDCPNIFTY 120 / SENSEX 20→25) | §1.2, §9.1 | `VERIFIED_IN_SOURCE` (storage), `MISSING` (change-event awareness) | §2.4 above |
| Strike intervals (50/100/500-pt schemes etc.) | §1.2, §9.1 | `MISSING` | §2.3 above — no generation/validation rule, only emergent listed strikes |
| Tick size (₹0.05) | §1.2, §9.1 | `VERIFIED_IN_SOURCE` | `exchange_instruments.tick_size NUMERIC(8,4) DEFAULT 0.05`; `derivative_contracts.tick_size NUMERIC(18,6) NOT NULL` — two different numeric scales for the same constant, not unified (pre-existing note from the historical matrix, re-confirmed here) |
| Expiry day rule (NSE Tuesday post-June-2025 / BSE Thursday) | §9.1, `[NSE-2]` | `MISSING`/gap | §2.2 above — `DerivativeExpiryResolver` hard-codes Thursday, not Tuesday, for NSE monthly expiry resolution; this is now a stale/incorrect default relative to the PDF's own cited circular |
| Settlement type (cash index vs. physical stock) | §1.1, §9.1 | `MISSING` | §4 above |
| 184-byte Kite Full Mode packet / fixed-5-level depth | §6.1 Component 1 | `VERIFIED_IN_SOURCE` | §4 above — `KiteBinaryPacketDecoder` |
| Microprice / OBI computation | §1.3, §6.1 Component 1 | `NOT_SUPPORTED` (by Service 1 design) | Raw depth is captured (`OrderBookDepth`); Microprice/OBI are *not* pre-computed or persisted by Service 1 — consistent with `HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §17, which assigns this computation to S2 even though the PDF's own component diagram nominally places it in "Component 1" |
| Greeks / IV / SVI surface | §2.5, §6.1 Components 3–5 | `NOT_SUPPORTED` (explicit Service 1/2 scope boundary) | No Greeks/IV/SVI code anywhere in `src/main/java`; confirmed absent, by design |
| Settlement VWAP window (15:00–15:30 IST) | §1.1, §6.3 | `MISSING` | No dedicated "final settlement VWAP" computation exists; `NormalizedTick.averagePrice` is whole-day VWAP-to-date, a different window entirely (re-confirmed from historical matrix §16, not re-litigated in depth here) |

---

## Summary verdict for this deliverable

Service 1's genuinely strong, verified domain-specific implementations are: the
pre-open/regular/post-close session-state model, the provider-agnostic canonical-instrument
identity design, fixed-5-level Kite depth capture, OI tracked distinctly from volume, daily
automated instrument-master refresh, and (newly confirmed in this pass) India VIX as a
default-subscribed, regime-driving instrument. The most consequential **newly identified**
gaps in this pass — not previously called out at this level of specificity in the historical
docs — are: (1) the NSE holiday calendar is a 4-holiday hard-coded stub, materially
undercounting the ~14-15 real annual holidays, directly undermining the PDF's own
"`T_eff` requires an exact holiday calendar" requirement; and (2) `DerivativeExpiryResolver`
still hard-codes Thursday expiry for monthly contracts, which is stale against the PDF's own
cited NSE Tuesday-expiry circular (`[NSE-2]`, effective since June 2025) — a correctness
regression specific to this environment's calendar logic that the PDF's own exchange-rules
citations expose.
