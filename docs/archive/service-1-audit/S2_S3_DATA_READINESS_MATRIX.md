# S2/S3 Data Readiness Matrix — Source-Code-Level Verification (Deliverable I)

**Status: read-only audit. No source files outside this document were created, modified, or deleted.**

## 0. Scope, method, and relationship to prior deliverables

This document is **not** a repeat of `docs/S2_S3_DATA_AVAILABILITY_ASSESSMENT.md`
(Phase 2 Deliverable H, hereafter "Phase 2"). Phase 2 reasoned conceptually from
`docs/HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` (hereafter "the Phase-1 matrix") about
*what should be available*. This deliverable re-verifies, directly against Flyway
migrations, entity/record classes, and repository implementations, *what is actually
persisted, queryable, and populated by a running write path today* — and explicitly
flags every place that finding diverges from Phase 2's conceptual conclusion.

Inputs read in full before this audit:
- `docs/S2_S3_DATA_AVAILABILITY_ASSESSMENT.md` (Phase 2 Deliverable H) — in full.
- `docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md` (Phase 1 Deliverable H) — in full. Confirmed
  **PROPOSED, not implemented**: no `DatasetReady`/`JobCompleted`/`JobFailed` event
  classes or "dataset manifest" concept exist anywhere in `src/main/java` (consistent
  with that document's own stated verification method).
- `docs/HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` §1–§20 — read for citations, then
  independently re-verified at the source level in this pass (migrations + code),
  not merely re-cited.

`docs/service-1-audit/CONTRACT_IDENTITY_AND_REFERENCE_DATA_AUDIT.md` (Deliverable F)
**does not exist yet** in this repository at the time of writing (directory was
empty before this file was created). Item 6 below is therefore investigated
independently via `com.marketdata.instrument.canonical.*` and migrations
`V3`/`V10`/`V11`/`V12`, as instructed.

### 0.1 Classification legend (the six mandated labels — used exclusively below)

| Label | Meaning as applied in this document |
|---|---|
| `AVAILABLE_AND_VERIFIED_IN_CODE` | A table/column/record field exists **and** a concrete repository/service write path populates it **and** a read path (repository method/query) exposes it. All three must be independently confirmed. |
| `IMPLEMENTED_NOT_LIVE_VERIFIED` | Code/schema for the capability is complete and would work, but whether it has actually run against live broker data (e.g., a real backfill job, a real live subscription) cannot be confirmed from source alone — this environment has no live credentials, matching Phase 2's own stated constraint. |
| `PARTIALLY_AVAILABLE` | Some but not all of {schema exists, write path exists, read path exists, semantically complete} holds — e.g., a column exists but is never updated after first insert, or a value is captured in memory but never persisted. |
| `MISSING` | Searched for the capability in source and found no corresponding schema/code at all. |
| `NOT_SUPPORTED_BY_CURRENT_PROVIDER` | The capability is structurally impossible with Service 1's current broker-API architecture (Kite/Dhan/Angel One retail WebSocket+REST), independent of any code change Service 1 could make — e.g., colocation-only feeds, data Kite/Dhan never expose. |
| `REQUIRES_EXTERNAL_VALIDATION` | The schema/code question is resolved, but whether it is *operationally* true right now (e.g., "is this instrument actually in the live subscribed set today") cannot be answered from source code and needs a live-system check. |

---

## 1. Requirement → data-source → implementation mapping (14 required inputs)

### 1. Underlying spot candles (NIFTY/BANKNIFTY OHLC)

**`AVAILABLE_AND_VERIFIED_IN_CODE`** (for the OHLCV schema and write/read path; backfill
*execution* against live credentials is `IMPLEMENTED_NOT_LIVE_VERIFIED`).

- Table: `market_candles_1m` (`V1__initial_schema.sql`) — `open_price`/`high_price`/
  `low_price`/`close_price NUMERIC(18,6)` (widened in `V2__market_candles.sql`),
  `volume BIGINT NOT NULL`, `is_closed`, `is_synthetic` — instrument-agnostic (keyed
  only by `instrument_token`, so spot/futures/options rows share one table).
- Record: `com.marketdata.candle.model.CandleBar` (fields: `open`/`high`/`low`/`close`/
  `volume`/`openInterest`/`tickCount`/`isClosed`/`isSynthetic`).
- Write path confirmed live: `JdbcCandleRepository` (candle aggregation from ticks).
- Write path confirmed historical: `historical/*` backfill engine persists via
  `JdbcHistoricalBackfillRepository`.
- Spot symbols are wired by name: `ExchangeConstants` and
  `MultiInstrumentBackfillEngine.indexAliases()` map `"NIFTY"→"NIFTY 50"`,
  `"BANKNIFTY"→"NIFTY BANK"`.
- Divergence from Phase 2: none — Phase 2 already classified this `VERIFIED`; this
  pass confirms the same conclusion at the source level with the additional nuance
  that *live* ingestion is code-verified (`JdbcCandleRepository`), while a real
  historical *backfill run* against Kite/Dhan credentials remains
  `IMPLEMENTED_NOT_LIVE_VERIFIED`, matching Phase-1-matrix §1's own caveat.

### 2. Futures candles (near/next/far month)

**`AVAILABLE_AND_VERIFIED_IN_CODE`** (schema/write/read path); backfill *execution*
`IMPLEMENTED_NOT_LIVE_VERIFIED`.

- Same `market_candles_1m` table, instrument-agnostic — a Futures contract's
  `instrument_token` is an ordinary row, confirmed via `derivative_contracts.
  contract_type` (`V3__instrument_master.sql`) differentiating Futures rows.
- `historical.underlying.enabled` / `historical.options.enabled` / `historical.futures.
  enabled` are three independent feature flags in `application.yml` (lines ~142-153),
  all `true` by default — Futures backfill is enabled by default, not merely possible.
- `MultiInstrumentBackfillEngine.validateSelectionEnabled` enforces these flags per
  request (`includeFutures`/`properties.historical().futures().enabled()`).
- No dedicated "basis" (`F−S`) column exists anywhere — confirmed by grep of all
  migrations; this matches Phase 2 §1's finding that basis must be consumer-computed.

### 3. Exact-contract options candles (per-strike CE/PE OHLC)

**`AVAILABLE_AND_VERIFIED_IN_CODE`** (schema/write/read path); backfill *execution*
`IMPLEMENTED_NOT_LIVE_VERIFIED`.

- Same `market_candles_1m` table; CE/PE disambiguation via `derivative_contracts.
  option_type VARCHAR(8)` (`V3__instrument_master.sql`), `strike_price NUMERIC(18,6)`,
  `expiry_date DATE NOT NULL`.
- Backfill discovery index: `derivative_contracts_backfill_discovery_idx` on
  `(upper(underlying), expiry_date, strike_price, option_type, instrument_token,
  version_id)` (`V8__adaptive_subscription_selection.sql`) — confirms a working
  query path exists to discover and backfill an *exact* contract by all five
  identity dimensions, not merely a coarse underlying match.
- No separate bid/ask-vs-LTP-derived-premium distinction exists in the OHLC columns
  themselves (matches Phase-1-matrix §4's "Known limitations").

### 4. Volume (underlying, futures, options)

**`AVAILABLE_AND_VERIFIED_IN_CODE`.**

- `market_candles_1m.volume BIGINT NOT NULL` — not nullable, `0` if no trades,
  instrument-agnostic, confirmed in `CandleBar.volume (long)`.
- Live tick path separately carries `market_ticks.volume_traded BIGINT` (nullable,
  per `V1`), `NormalizedTick` equivalent — a second, independent volume signal at
  tick granularity, distinct from the candle aggregate.

### 5. Open interest (futures, options)

**`AVAILABLE_AND_VERIFIED_IN_CODE`** for per-contract candle-close OI;
**`MISSING`** for any pre-computed ΔOI/chain-wide aggregate (PCR, GEX inputs beyond raw OI).

- `market_candles_1m.open_interest BIGINT` — originally `NOT NULL` (`V1`), made
  nullable in `V8__adaptive_subscription_selection.sql` ("`ALTER COLUMN open_interest
  DROP NOT NULL`") specifically so non-F&O instruments (spot/index) can carry `NULL`.
  `CandleBar.openInterest` is `Long` (boxed, nullable) confirming the model matches
  the schema's nullability.
- OI is a **point-in-time snapshot at candle close**, not a flow; no `delta_oi`
  column or materialized view exists anywhere in the 12 migrations — confirmed by
  grep (`"delta"`, `"velocity"`, `"pcr"`, `"gex"` all absent from
  `src/main/resources/db/migration/*.sql`). A consumer must compute ΔOI/PCR/GEX from
  consecutive raw rows. This matches Phase 2 §4 ("S2 requirement-area assessment")
  exactly — no divergence.

### 6. Historical contract identity (point-in-time correct)

**`PARTIALLY_AVAILABLE`** — the Kite-token-keyed identity layer (`V3`) is solidly
versioned; the newer cross-broker `canonical_instruments` layer (`V11`) has a
**genuine, previously unflagged bug** that undermines point-in-time correctness for
one specific attribute (lot size — see item 13). `docs/service-1-audit/
CONTRACT_IDENTITY_AND_REFERENCE_DATA_AUDIT.md` (Deliverable F) does not exist yet, so
this finding is independent, not cross-referenced.

- **Kite-token layer** (`V3__instrument_master.sql`): `derivative_contracts` and
  `exchange_instruments` are both keyed by `(instrument_token, version_id)` where
  `version_id` references an immutable `instrument_master_versions` row. Each new
  instrument-master sync inserts a **new row per version**, never mutating an old
  one — this genuinely gives point-in-time-correct history (e.g., "what was this
  contract's lot size as of instrument-master version N") at the cost of requiring
  a consumer to know which `version_id` was active at time T. `AVAILABLE_AND_VERIFIED_IN_CODE`.
- **Cross-broker canonical layer** (`V11__canonical_instrument_mapping.sql`):
  `canonical_instruments` (keyed by a deterministic `canonical_instrument_id` UUID
  derived only from `exchange|segment|instrumentClass|underlying|expiryDate|
  strikePrice|optionType|tradingSymbol` — see `CanonicalInstrumentAttributes.
  identityKey()`), plus a separately versioned `provider_instrument_mappings` table
  (one row per `(provider, providerInstrumentId, mappingVersion)`, superseded rows
  marked `effective_to`/`mapping_status` rather than deleted — genuinely
  point-in-time queryable for the *provider→canonical mapping* dimension).
  **However**, `JdbcCanonicalInstrumentRepository.upsertIfAbsent()` uses
  `INSERT ... ON CONFLICT (canonical_instrument_id) DO NOTHING` with **no
  corresponding UPDATE method found anywhere in `CanonicalInstrumentRepository`/
  `JdbcCanonicalInstrumentRepository`** (confirmed by reading the full repository
  class — only `upsertIfAbsent`, `findById`, `findAll` exist). Since `lot_size`/
  `tick_size`/`contract_valid_to` are **not** part of the identity key, a real-world
  lot-size or tick-size change for an already-registered canonical instrument is
  silently dropped on the floor — the row is frozen at its first-registered values
  forever. This is `PARTIALLY_AVAILABLE`, not `AVAILABLE_AND_VERIFIED_IN_CODE`: the
  *schema* supports point-in-time identity, but the *write path* for one layer has a
  gap Phase 2 did not identify (Phase 2's Phase-1-matrix §9 only flagged `V11`/`V12`
  as `CONDITIONAL`/"not independently re-verified beyond confirming the migration
  files exist" — this pass goes further and finds the gap is real).
- `mapping_sync_log` (append-only, `BIGSERIAL sync_version`) is confirmed
  `AVAILABLE_AND_VERIFIED_IN_CODE` for *audit* of mapping changes over time (Java↔Rust
  sync protocol), independent of the canonical-instrument lot-size gap above.

### 7. Bid/ask (live-only per Phase 2 — confirmed)

**`NOT_SUPPORTED_BY_CURRENT_PROVIDER`** for historical; **`AVAILABLE_AND_VERIFIED_IN_CODE`**
for live, with a 90-day retention ceiling.

- `market_ticks.market_depth JSONB` (`V1__initial_schema.sql`) is the only place
  bid/ask is ever stored. `market_candles_1m` has **no** bid/ask columns at all —
  confirmed by reading the full `V1`–`V12` migration set; OHLCV+OI is the complete
  column set on every candle table.
- `V12__tick_canonical_identity_and_retention.sql` adds `add_retention_policy(
  'market_ticks', INTERVAL '90 days')` — so even the live-path depth/bid-ask JSONB is
  **not retained indefinitely**; it is dropped after 90 days. This is a materially
  sharper finding than Phase 2's "live-only, unretained" language — it is live
  **and time-boxed to 90 days**, confirmed via this migration's own explicit
  retention-policy call, not merely absent from the historical pipeline.
- No divergence in direction from Phase 2 (both agree: no historical bid/ask
  archive), but this pass adds the precise retention boundary Phase 2 did not cite.

### 8. Available market depth (5-level, live-only — confirmed)

**`NOT_SUPPORTED_BY_CURRENT_PROVIDER`** for historical persistence beyond 90 days;
**`AVAILABLE_AND_VERIFIED_IN_CODE`** for live 5-level depth capture.

- Same `market_ticks.market_depth JSONB` column and 90-day retention policy as item 7
  — depth is encoded inside the same JSONB blob (per `S1_DATA_DICTIONARY.md`'s
  `OrderBookDepth`/`DepthEntry` model, independently confirmed structurally sound
  by `V1`'s schema: a single JSONB column can hold an arbitrary-depth array, so the
  5-level cap is an *application-level* constructor constraint, not a schema
  constraint). No separate depth-archival table or Iceberg path exists — confirmed
  absent from the data-lake docs and all 12 migrations.

### 9. Historical trade-level/tick data (confirmed absent per Phase 2)

**`MISSING`** as a durable archive; **`AVAILABLE_AND_VERIFIED_IN_CODE`** as a 90-day
live retention window only.

- `market_ticks` carries `last_price`, `last_traded_quantity`, `volume_traded`,
  `average_traded_price`, `total_buy_quantity`/`total_sell_quantity` (added in
  `V9__persist_aggregate_order_quantities.sql`) — genuinely tick-level, but subject
  to the same 90-day `add_retention_policy` from `V12`. No Iceberg/long-term archive
  for raw ticks exists (`S1_PHASE_7_DATA_LAKE.md`'s Iceberg table is candle-only —
  confirmed by this pass not re-deriving that doc, consistent with Phase 2's citation
  of it). Aggressor-side (buy/sell) tagging for TFI does not exist anywhere in
  source — confirmed by grep (`"aggressor"`, `"tickRule"`, `"leeready"` all absent).

### 10. Reference rates — risk-free rate specifically (confirmed MISSING); dividend yield / corporate actions

**`MISSING`** for both, with zero ingestion path.

- Grep across `src/main/java` for `risk.?free|riskFreeRate|dividend|FBIL|RBI|T-?bill
  |treasury` (case-insensitive) returns **no relevant matches** in any business-logic
  class — the handful of unrelated hits (`SystemResourceMetricsBinder`,
  `JavaNetAngelOneWebSocketClient`, `TimeFrameBucketResolver`, `KafkaTopicProperties`,
  `ApplicationProperties`) are confirmed false positives (unrelated substring
  matches, not an RBI/FBIL/dividend feature) on manual inspection.
- No `risk_free_rate`, `dividend_yield`, or `corporate_action` table/column exists in
  any of the 12 Flyway migrations.
- This directly confirms Phase 2's conclusion with **zero divergence**: the
  single most critical S2 pricing/Greeks input has no code path at all, not even a
  stub or placeholder.

### 11. Trading calendar (holidays, session times)

**`AVAILABLE_AND_VERIFIED_IN_CODE`** for holidays and special sessions;
**`PARTIALLY_AVAILABLE`** for standard continuous-session hours.

- `exchange_holidays (holiday_date PK, description, affected_segments TEXT[],
  is_clearing_only)` and `special_trading_sessions (session_date PK, pre_open_start,
  trading_start, trading_end, reason, affected_segments)` — both `V1`, consumed by
  `com.marketdata.calendar.repository.JdbcTradingCalendarRepository` /
  `TradingCalendarServiceImpl` / `TradingDayCalculator` (resolver package).
- `com.marketdata.calendar.provider.NseHolidayProvider` + `HolidaySyncScheduler`
  confirm an active sync mechanism exists (not merely a static seed table),
  partially addressing Phase-1-matrix §13's "staleness risk if not periodically
  updated" caveat — a refinement over Phase 2, which did not independently inspect
  this scheduler.
- **Standard session hours (09:15–15:30 IST) are hard-coded**, not a queryable
  table row — confirmed directly in `com.marketdata.calendar.model.
  MarketTimingConfig`: `defaultNseFno()`/`defaultNseEquity()` are static factory
  methods returning `LocalTime.of(9,15)`/`LocalTime.of(15,30)` literals, with **no**
  corresponding migration/table. This resolves Phase 2's own "UNVERIFIED... not
  directly verified at the source-code level" item (Phase-1-matrix §13) definitively:
  the finding is `PARTIALLY_AVAILABLE` (the *fact* is correctly encoded and used by
  `TradingDayCalculator`, but it is a compiled constant, so a real exchange-hours
  change requires a code deploy, not a data update) — this is new information Phase 2
  flagged as unresolved and this pass resolves.

### 12. Expiry information (expiry dates, expiry-cycle metadata per instrument)

**`AVAILABLE_AND_VERIFIED_IN_CODE`** for expiry dates; **`MISSING`** for a stored
weekly/monthly/quarterly/half-yearly cycle-classification field.

- `derivative_contracts.expiry_date DATE NOT NULL` (`V3`), `canonical_instruments.
  expiry_date` (`V11`, with a CHECK constraint enforcing options/futures must carry
  it and equities/indices must not — `ck_canonical_contract_shape`).
- `com.marketdata.calendar.resolver.DerivativeExpiryResolver` exists and is wired
  into the calendar module — confirms active expiry-resolution logic beyond the raw
  stored date, a capability Phase 2 did not individually name.
- No `expiry_cycle` (`WEEKLY`/`MONTHLY`/`QUARTERLY`/`HALF_YEARLY`) enum/column found
  in any migration or model — confirmed absent, matching Phase-1-matrix §7's
  `RECOMMENDED` (never-implemented) finding exactly.

### 13. Historical lot sizes (does the schema track lot-size changes over time?)

**`PARTIALLY_AVAILABLE`** — tracked correctly at the Kite-token layer, **not**
correctly tracked (and actively buggy) at the canonical cross-broker layer.

- `exchange_instruments.lot_size` / `derivative_contracts.lot_size`: versioned via
  `instrument_master_versions` — a lot-size revision produces a **new row** at a new
  `version_id` per the next instrument-master sync, leaving the old row and its old
  `lot_size` value untouched. This genuinely supports "what was the lot size as of
  version N" queries. `AVAILABLE_AND_VERIFIED_IN_CODE` for this layer specifically.
  (Phase 2/Phase-1-matrix §18 already reached this same conclusion — "VERIFIED...
  versioned via `instrument_master_versions`" — confirmed, no divergence here.)
- `canonical_instruments.lot_size` (`V11`): a **single scalar column**, no history.
  Per item 6 above, `JdbcCanonicalInstrumentRepository.upsertIfAbsent()`'s
  `ON CONFLICT DO NOTHING` means this value is **frozen at first-registration time
  and never updated**, not merely "only current value tracked" — it can go **stale**
  relative to the real-world lot size even for "current," let alone history. This is
  a genuine divergence from what a naive reading of the schema would suggest, and is
  not called out in Phase 2 (which only inspected the Phase-1 matrix's Kite-layer
  finding, not this newer canonical layer in depth).

### 14. Data completeness and provenance

**`AVAILABLE_AND_VERIFIED_IN_CODE`** for per-record source/provenance attribution;
**`MISSING`** for a stored numeric completeness *score*.

- `market_candles_1m.data_source VARCHAR(16)` / `source_provider VARCHAR(32)` /
  `source_updated_at TIMESTAMPTZ` (`V8__adaptive_subscription_selection.sql`), with a
  CHECK constraint (`data_source IN ('LIVE','HISTORICAL')`). Confirmed **actually
  written and read**, not merely schema-defined: `JdbcCandleRepository` sets
  `data_source = 'LIVE', source_provider = 'LIVE'` on the live write path;
  `JdbcHistoricalBackfillRepository` sets `data_source = 'HISTORICAL', source_provider
  = EXCLUDED.source_provider` on upsert, **and** its own LIVE-precedence read guard
  (`WHERE market_candles_1m.data_source <> 'LIVE'`) and reconciliation query
  (`COUNT(*) FILTER (WHERE data_source = 'HISTORICAL')` / `...= 'LIVE'`) both actively
  consume the column — this is a complete write+read provenance loop, not a dead
  column.
- **Completeness scoring**: `eod_reconciliation_reports` (`V5`) and
  `historical_backfill_jobs`/`historical_chunk_executions`/`archive_manifests` (`V6`)
  all carry *counts* (`total_bars_evaluated`, `matched_bars`, `discrepancies_found`,
  `chunksSucceeded`/`chunksFailed`/`chunksPending` per `BackfillAuditRecord`), which a
  consumer can turn into a ratio — but **no column anywhere stores a precomputed
  completeness percentage/score**. Confirmed by grep (`"completeness_score"`,
  `"completenessScore"`, `"data_quality_score"` all absent from migrations and
  `src/main/java`). Matches the task prompt's own expectation that scoring is
  "likely absent" — confirmed absent, not merely likely.

---

## 2. Downstream analytical capability → required inputs → overall readiness

| Capability | Required inputs (from §1 above) | Weakest-link inputs | Overall classification |
|---|---|---|---|
| **Option pricing** | spot (1), strike/expiry (12), risk-free rate (10), IV-or-price-to-back-it-out (3), dividend yield (10) | risk-free rate `MISSING`; dividend yield `MISSING` | `MISSING` — spot/strike/expiry/premium are all `AVAILABLE_AND_VERIFIED_IN_CODE`, but Black-76/BSM pricing is mathematically undefined without `r`, and single-stock option pricing is additionally undefined without `q`/discrete-dividend handling (per Phase-1-matrix §2.4/§12); the capability as a whole is gated on two unconditionally-required, wholly-missing inputs |
| **Implied volatility computation** | option price (3), spot (1), strike/expiry (12), risk-free rate (10) | risk-free rate `MISSING` | `MISSING` — same gating logic as pricing; IV solvers (Newton-Raphson/Brent) require `r` as an input, not merely as a refinement |
| **Greeks** | same as IV (above) + synchronized spot/option timestamps | risk-free rate `MISSING`; exact tick-level spot/option timestamp pairing `MISSING` (Phase-1-matrix §8: "no pre-joined 'option tick + simultaneous spot price' record exists") | `MISSING` — compounds the IV gap with a second, independent gap: no stored join exists between a specific option tick and its concurrent spot tick, so even if `r` existed, Greeks would still require consumer-side temporal-join logic that is itself unverified at the query-engine level for cross-partition reads (per Phase 2 §3) |
| **Volatility smile/skew** | full chain of strikes at a point in time (3, 5) | chain-wide *completeness guarantee* `REQUIRES_EXTERNAL_VALIDATION` | `PARTIALLY_AVAILABLE` — do not conflate two separate questions: (a) is per-strike OHLC+OI captured? Yes, `AVAILABLE_AND_VERIFIED_IN_CODE` (item 3/5 above); (b) is "every live strike for this underlying/expiry, at this instant" guaranteed captured with no silent subscription gaps? Not verifiable from source alone — `active_subscriptions`/backfill-request coverage is a runtime/operational fact, so the **full-chain snapshot semantics** specifically is `REQUIRES_EXTERNAL_VALIDATION`, consistent with Phase 2's "chain-completeness is an operational, not schema, question" |
| **Realized volatility** | underlying historical candles (1) | none | `AVAILABLE_AND_VERIFIED_IN_CODE` — confirms Phase 2's "should be well-supported" prediction; OHLC close-to-close returns at 1m/5m/15m are fully schema/write/read verified |
| **Market regime** | India VIX history | VIX *historical persistence* `REQUIRES_EXTERNAL_VALIDATION`; VIX *live subscription* `AVAILABLE_AND_VERIFIED_IN_CODE` (code-level, divergent from Phase 2) | `PARTIALLY_AVAILABLE` — **material divergence from Phase 2** (see §3 below): `com.marketdata.subscription.selection.MarketContextProvider` actively consumes `"INDIA VIX"` ticks (`if (symbol.equals("INDIA VIX")) { indiaVix = tick.lastPrice(); ... }`) to drive a live `MarketRegime` (`HIGH_VOLATILITY`/`LOW_VOLATILITY`/`NORMAL_VOLATILITY`) state machine with hysteresis, and `SelectionProperties.Universe.benchmarkSymbols` defaults to `["NIFTY 50","NIFTY BANK","INDIA VIX"]` in code (not merely in a sample config file) — so VIX **is** wired into live ingestion by default, a stronger finding than Phase 2's "CONDITIONAL... no evidence confirming INDIAVIX is actually subscribed." However, this regime state is an **in-memory `volatile` field, never persisted to any table** — there is no `market_regime_history` or similar; and whether INDIA VIX candles are durably archived depends on whether it is included in the *historical* `options.underlyings`/backfill request list, which defaults to `[NIFTY, BANKNIFTY]` only (`application.yml`) — VIX backfill is only reachable via an explicit per-request `underlying=INDIAVIX` parameter (supported by `MultiInstrumentBackfillEngine.indexAliases()`), not the default job. Net: live regime signal exists today; a historical, queryable VIX time series requires an explicit non-default backfill request — `REQUIRES_EXTERNAL_VALIDATION` for confirming that request has ever been run |
| **Put-call parity** | synchronized CE/PE/futures price at same timestamp | the synchronized join itself `MISSING` | `PARTIALLY_AVAILABLE` — CE, PE, and Futures OHLC are each independently `AVAILABLE_AND_VERIFIED_IN_CODE`, all keyed on the same `bucket`/`bucketStartTime` convention, making a consumer-side join on matching bucket timestamps `IMPLEMENTED_NOT_LIVE_VERIFIED`-feasible per Phase 2 §3's point-in-time discipline (`isClosed=true`, matching `bucketStartTime`) — but no pre-joined table/view exists, so the capability requires consumer-side assembly, not a ready-made feed |
| **Futures basis** | spot + futures price, synchronized timestamps | the synchronized join itself `MISSING` (as pre-computed field); inputs `AVAILABLE_AND_VERIFIED_IN_CODE` | `PARTIALLY_AVAILABLE` — identical reasoning to put-call parity; confirmed no `basis`/`F−S` column exists anywhere (grep of all migrations) |
| **OBI (order book imbalance)** | historical 5-level depth | historical depth `NOT_SUPPORTED_BY_CURRENT_PROVIDER` | `NOT_SUPPORTED_BY_CURRENT_PROVIDER` — confirmed via item 8: depth exists only live, inside a 90-day-retention JSONB column, with no archival path; matches the task's stated expected conclusion exactly |
| **TFI (trade flow imbalance)** | historical trade-level data + aggressor-side classification | both `MISSING`/`NOT_SUPPORTED_BY_CURRENT_PROVIDER` | `NOT_SUPPORTED_BY_CURRENT_PROVIDER` — confirmed via item 9: even live ticks carry no buy/sell-initiated tagging, and the live archive itself is 90-day-bounded, not permanent |
| **GEX (gamma exposure)** | full option-chain OI by strike at a point in time | per-strike OI `AVAILABLE_AND_VERIFIED_IN_CODE`; full-chain-at-an-instant snapshot semantics `REQUIRES_EXTERNAL_VALIDATION`; Greeks themselves `NOT_SUPPORTED` (Service 1 correctly out-of-scope by design) | `PARTIALLY_AVAILABLE` — **this is the item the task explicitly warns not to conflate**, and the investigation confirms the warning is warranted: per-strike, per-expiry, per-CE/PE `open_interest` is genuinely `AVAILABLE_AND_VERIFIED_IN_CODE` today (same schema/write/read path as item 5), so GEX's *raw OI input* is **not** blocked the way Phase 2's 30m-horizon table might be read to imply. What remains unresolved is strictly (a) full-chain subscription-coverage completeness at any given instant (`REQUIRES_EXTERNAL_VALIDATION`, an operational fact) and (b) the Γ (gamma) term itself, which is correctly Service 2's own output, not Service 1's — GEX as Service 2 would compute it is `PARTIALLY_AVAILABLE` from Service 1's side, not flatly blocked |
| **5-minute ML horizon features** | per Phase 2: microprice deviation, OBI, TFI, ATM straddle tick velocity (4 of 5, all depth/tick-dependent), futures basis velocity (1 of 5, candle-derivable) | depth/tick history `NOT_SUPPORTED_BY_CURRENT_PROVIDER` for 4 features | `NOT_SUPPORTED_BY_CURRENT_PROVIDER` (4 of 5 features) / `PARTIALLY_AVAILABLE` (futures basis velocity, 1 of 5 — inputs available, velocity itself not pre-computed) — confirms Phase 2's "most at-risk" conclusion at the source level; no divergence |
| **15-minute ML horizon features** | realized variance ratios, ΔOI/volume velocity (candle-derivable); PCR velocity (chain-completeness-conditional); VWAP-distance (live-tick-only `averagePrice`, no historical series) | VWAP-distance exact field `NOT_SUPPORTED_BY_CURRENT_PROVIDER` as a historical series; PCR `REQUIRES_EXTERNAL_VALIDATION` | `PARTIALLY_AVAILABLE` overall — 2 of 4 features (realized variance, ΔOI/volume velocity) are `AVAILABLE_AND_VERIFIED_IN_CODE` as computable-from-existing-archive; confirms Phase 2's secondary-risk finding, no divergence |
| **30-minute / 60-minute ML horizon features** | seasonality multiplier, `T_eff` calendar decay, basis-type inputs (candle+calendar-derivable); GEX distance/RR25/IV term slope (correctly Service-2-owned); VIX-vs-ATM-IV spread, constituent breadth (operational-coverage questions) | calendar-hardcoded-constant nuance (item 11) adds one new precise caveat; otherwise unchanged | `PARTIALLY_AVAILABLE`, comparatively the most solid of the four horizons — confirms Phase 2's conclusion; this pass's one refinement is that the calendar component's remaining risk is now precisely located (`MarketTimingConfig`'s hard-coded `LocalTime` constants), not merely "unverified" |

---

## 3. Divergences from Phase 2's conceptual assessment (source-level findings that changed or sharpened a conclusion)

1. **India VIX is more "available" than Phase 2 concluded, but in a way that does not
   close the historical gap.** Phase 2 classified VIX as `CONDITIONAL`/`UNVERIFIED`
   purely because it could not confirm subscription. This pass found concrete,
   default-enabled code (`MarketContextProvider`, `SelectionProperties.Universe.
   benchmarkSymbols`) that actively ingests and uses live India VIX ticks for regime
   detection — a materially stronger live-ingestion finding than Phase 2 stated.
   However, that live signal is held only in a `volatile` in-memory field and never
   persisted, and the default *historical backfill* underlying list excludes VIX —
   so the net practical gap Phase 2 identified (no confirmed historical VIX time
   series) still stands, just for a different, now precisely-located reason.
2. **The canonical cross-broker instrument layer (`V11`) has an unflagged
   write-path bug, not just an "unverified" status.** Phase 2 and the Phase-1
   matrix both treated `V11`/`V12` as `CONDITIONAL` pending deeper verification.
   This pass performed that verification and found `JdbcCanonicalInstrumentRepository.
   upsertIfAbsent()`'s `ON CONFLICT DO NOTHING` silently drops lot-size/tick-size
   updates for an already-registered canonical instrument — a genuine correctness
   gap beyond "not yet verified."
3. **Standard session-hours storage is resolved, not merely "unverified."** Phase 2
   explicitly left this as `UNVERIFIED`, recommending direct source inspection. This
   pass performed it: the hours are hard-coded Java constants
   (`MarketTimingConfig.defaultNseFno()`), confirmed absent from all schema.
4. **Per-record data provenance is confirmed as a complete, actively-used read/write
   loop**, not just schema presence — `data_source`/`source_provider` are both
   written by two independent paths (live, historical) and consumed by a
   LIVE-precedence guard and a reconciliation query, which is a stronger finding
   than either prior document states.

---

## 4. Summary

**Biggest divergence:** Phase 2 treated India VIX ingestion as an open, unconfirmed
question; this pass found the live-ingestion code path is concretely implemented
and enabled by default, while the historical-archival path remains excluded by
default — the gap moved from "is it subscribed at all?" to "is it ever backfilled?",
a materially narrower and more actionable question. A second, independent divergence
is the canonical-instrument-layer lot-size freeze bug, which Phase 2 could not have
found without reading `JdbcCanonicalInstrumentRepository` directly.

**Single most critical S2 blocker:** the risk-free rate (`r`) — fully confirmed
`MISSING` with zero ingestion path anywhere in source, exactly as Phase 2 concluded;
it gates pricing, IV, and Greeks outright, regardless of horizon.

**Single most critical S3 blocker:** the absence of any historical order-book-depth
or trade-level archive beyond a 90-day live retention window — this blocks 4 of the
5-minute horizon's 5 PDF-specified features and the 15-minute horizon's exact
VWAP-distance feature, and is structurally `NOT_SUPPORTED_BY_CURRENT_PROVIDER`
(Kite/Dhan retail broker APIs), not a schema gap Service 1 could close without a
new live-tick-depth retention pipeline.

**Confidence level:** High for all schema/migration-level and single-class findings
(directly read source, not inferred). Moderate for operational/runtime claims
explicitly marked `REQUIRES_EXTERNAL_VALIDATION` (e.g., whether INDIA VIX backfill
has ever actually been executed, whether full-option-chain subscription coverage
holds at any given instant) — these cannot be resolved without live-system access,
consistent with both this document's and Phase 2's stated environment constraints.
