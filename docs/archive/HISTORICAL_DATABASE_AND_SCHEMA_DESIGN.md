# Historical Database and Schema Design (Service 1)

**Status of this document:** NEW. No prior
`HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` existed in this repository before this pass
(verified via `view`/`glob` before writing). This document is **documentation-only** —
no migration was written or executed to produce it; all "Schema Gaps" below are
proposals only.

**Source of truth:** every table/column/type/index/constraint in §1 is cited directly
from the actual Flyway migration files in
`src/main/resources/db/migration/V1..V12*.sql`, read in full for this document. If this
document and a migration file ever disagree, the migration file (and the running
schema it produces) wins.

## 1. Current historical-data-relevant schema (as implemented)

### 1.1 `market_candles_1m` — primary historical (and live) OHLCV store

Defined in `V1__initial_schema.sql`; altered by `V2__market_candles.sql` and
`V7__historical_candle_provenance.sql`.

| Column | Type | Constraints / notes |
|---|---|---|
| `bucket` | `TIMESTAMPTZ` | Hypertable partition column (`create_hypertable`, V1). Part of PK. |
| `instrument_token` | `BIGINT` | Part of PK. |
| `timeframe` | `VARCHAR(8)` | Default `'1m'`. Part of PK (added via V1's idempotent `ADD COLUMN IF NOT EXISTS` + PK-widening `DO $$` block). |
| `open_price` | `NUMERIC(18,6)` | `NOT NULL`; widened from `NUMERIC(12,4)` in V2. |
| `high_price` | `NUMERIC(18,6)` | `NOT NULL`; widened in V2. |
| `low_price` | `NUMERIC(18,6)` | `NOT NULL`; widened in V2. |
| `close_price` | `NUMERIC(18,6)` | `NOT NULL`; widened in V2. |
| `volume` | `BIGINT` | `NOT NULL`. |
| `open_interest` | `BIGINT` | `NOT NULL` originally (V1); made nullable in V7 ("spot indices have no OI"). |
| `tick_count` | `INT` | `NOT NULL`. |
| `is_closed` | `BOOLEAN` | Default `TRUE`. |
| `is_synthetic` | `BOOLEAN` | Default `FALSE` (added via V1 idempotent block). |
| `data_source` | `VARCHAR(16)` | Added in V7, default `'LIVE'`, `CHECK (data_source IN ('LIVE','HISTORICAL'))`. |
| `source_provider` | `VARCHAR(32)` | Added in V7, default `'LIVE'` (i.e., tags which broker/backfill produced the row). |
| `source_updated_at` | `TIMESTAMPTZ` | Added in V7, default `NOW()`. |
| **PK** | | `(bucket, instrument_token, timeframe)`. |
| **Indexes** | | `market_candles_1m_token_bucket_idx (instrument_token, bucket DESC)` (V2); `market_candles_1m_source_token_bucket_idx (data_source, instrument_token, bucket DESC)` (V7). |
| **Compression** | | TimescaleDB native compression enabled, `compress_segmentby='instrument_token'`, `compress_orderby='bucket DESC'` (V2). |
| **Hypertable** | | `create_hypertable('market_candles_1m', 'bucket', if_not_exists => TRUE)` (V1). |

This is the single table serving both live-ingestion-derived and
historical-backfill-derived candles; `data_source`/`source_provider` distinguish
provenance, and upsert logic (application-level, in
`JdbcHistoricalBackfillRepository`) enforces LIVE-vs-HISTORICAL precedence so a
backfilled row never silently overwrites a live-derived one.

### 1.2 `historical_backfill_jobs` — backfill job tracking

Defined in `V6__historical_backfill_and_archive.sql`; altered by `V7` (adds
`is_derivative`).

| Column | Type | Constraints / notes |
|---|---|---|
| `job_id` | `UUID` | PK. |
| `instrument_token` | `BIGINT` | `CHECK (instrument_token > 0)`. |
| `trading_symbol` | `TEXT` | `NOT NULL`. |
| `timeframe` | `VARCHAR(32)` | `NOT NULL`. |
| `start_time` / `end_time` | `TIMESTAMPTZ` | `NOT NULL`; `CHECK (end_time >= start_time)`. |
| `total_chunks` / `completed_chunks` | `INTEGER` | Default `0`. |
| `total_candles_persisted` | `BIGINT` | Default `0`. |
| `state` | `VARCHAR(32)` | `NOT NULL` (job lifecycle state, incl. `CANCELLED` since Phase 6). |
| `error_message` | `TEXT` | Nullable. |
| `created_at` / `updated_at` | `TIMESTAMPTZ` | `NOT NULL`. |
| `is_derivative` | `BOOLEAN` | Added V7, default `FALSE` — drives `NSE_FNO` vs `NSE_EQUITY` trading-calendar segment selection for gap detection. |
| **Indexes** | | `historical_backfill_jobs_token_created_idx (instrument_token, created_at DESC)`; `historical_backfill_jobs_state_updated_idx (state, updated_at)`. |

### 1.3 `historical_chunk_executions` — per-chunk audit trail

Defined in `V6`; uniqueness constraint added in `V7`.

| Column | Type | Constraints / notes |
|---|---|---|
| `chunk_id` | `UUID` | PK. |
| `job_id` | `UUID` | `NOT NULL`, `REFERENCES historical_backfill_jobs(job_id)`. |
| `instrument_token` | `BIGINT` | `CHECK (instrument_token > 0)`. |
| `chunk_start_time` / `chunk_end_time` | `TIMESTAMPTZ` | `NOT NULL`; `CHECK (chunk_end_time >= chunk_start_time)`. |
| `candles_received` | `INTEGER` | Default `0`. |
| `execution_duration_ms` | `BIGINT` | Default `0`. |
| `status` | `VARCHAR(32)` | `NOT NULL` (per-chunk outcome). |
| `failure_reason` | `TEXT` | Nullable — backs the reconciliation report's rejected-chunk list. |
| `executed_at` | `TIMESTAMPTZ` | `NOT NULL`. |
| **Index** | | `historical_chunk_executions_job_idx (job_id, executed_at)`. |
| **Unique index (V7)** | | `historical_chunk_executions_job_window_uidx (job_id, chunk_start_time, chunk_end_time)` — prevents duplicate chunk-execution rows for the same window. |

### 1.4 `archive_manifests` — data-lake archive manifest tracking

Defined in `V6`.

| Column | Type | Constraints / notes |
|---|---|---|
| `manifest_id` | `UUID` | PK. |
| `trading_date` | `DATE` | `NOT NULL`. |
| `target_table` | `VARCHAR(128)` | `NOT NULL` (e.g., the Iceberg table name). |
| `storage_uri` | `TEXT` | `NOT NULL` (Garage/S3 object path). |
| `record_count` | `BIGINT` | Default `0`. |
| `compressed_size_bytes` | `BIGINT` | Default `0`. |
| `checksum_sha256` | `VARCHAR(64)` | `NOT NULL`. |
| `status` | `VARCHAR(32)` | `NOT NULL`. |
| `error_message` | `TEXT` | Nullable. |
| `started_at` / `completed_at` | `TIMESTAMPTZ` | `started_at NOT NULL`; `completed_at` nullable. |
| **Index** | | `archive_manifests_verified_lookup_idx (trading_date, target_table) WHERE status='VERIFIED'` (partial index). |

### 1.5 `dhan_historical_instrument_mappings` — Dhan-specific historical identity mapping

Defined in `V10__dhan_historical_instrument_mappings.sql`.

| Column | Type | Constraints / notes |
|---|---|---|
| `instrument_token` | `BIGINT` | PK. |
| `version_id` | `UUID` | `NOT NULL`; composite FK (with `instrument_token`) → `exchange_instruments`. |
| `security_id`, `exchange_segment`, `dhan_instrument` | `VARCHAR` | `NOT NULL`; `UNIQUE (security_id, exchange_segment, dhan_instrument)`. |
| `identity_exchange`, `identity_segment`, `identity_symbol`, `identity_instrument_type` | `VARCHAR` | `NOT NULL`. |
| `identity_underlying` | `VARCHAR(64)` | Nullable. |
| `identity_expiry` | `DATE` | Nullable (required for `FUT`/`CE`/`PE` via `ck_dhan_identity_contract`). |
| `identity_strike` | `NUMERIC(18,6)` | Nullable (required for `CE`/`PE`). |
| `identity_option_right` | `VARCHAR(2)` | Nullable; `CHECK (... IN ('CE','PE'))`. |
| `identity_lot_size` | `INT` | `NOT NULL`, `CHECK (>= 0)`. |
| `identity_tick_size` | `NUMERIC(12,6)` | `NOT NULL`, `CHECK (> 0)`. |
| `created_at` | `TIMESTAMPTZ` | Default `NOW()`. |
| **Checks** | | `ck_dhan_identity_type`, `ck_dhan_identity_option_right`, `ck_dhan_identity_lot_size`, `ck_dhan_identity_tick_size`, `ck_dhan_identity_contract` (shape invariant: options need expiry+strike+matching right; futures need expiry only; everything else needs none). |

### 1.6 `canonical_instruments` / `provider_instrument_mappings` / `mapping_sync_log` — provider-agnostic identity

Defined in `V11__canonical_instrument_mapping.sql` (used by historical backfill jobs
for cross-provider identity resolution, per `HISTORICAL_TARGET_ARCHITECTURE.md` §4).

`canonical_instruments`: `canonical_instrument_id UUID PK`, `instrument_class`
(`INDEX|EQUITY|FUTURE|OPTION`), `underlying`, `expiry_date`, `strike_price`,
`option_type` (`CE|PE`), `exchange`, `segment`, `lot_size` (`CHECK > 0`), `tick_size`
(`CHECK > 0`), `trading_symbol`, `status` (`ACTIVE|INACTIVE|DELISTED`),
`contract_valid_from`/`contract_valid_to`, `created_at`/`updated_at`; shape-invariant
`ck_canonical_contract_shape` (same pattern as Dhan's `ck_dhan_identity_contract`,
generalized across providers). Index:
`canonical_instruments_lookup_idx (exchange, segment, underlying, expiry_date,
strike_price, option_type)`.

`provider_instrument_mappings`: `id BIGSERIAL PK`, `provider`
(`KITE|DHAN|ANGEL_ONE`), `provider_instrument_id`, `canonical_instrument_id` (FK,
nullable only while `validation_status != 'VALID'`), `exchange`, `segment`,
`mapping_version`, `effective_from`/`effective_to` (append-only versioning — a
mapping row is never deleted/overwritten), `mapping_source`
(`INSTRUMENT_MASTER_SYNC|MANUAL_OVERRIDE|PROVIDER_API`), `mapping_status`
(`ACTIVE|SUPERSEDED|EXPIRED|REVOKED`), `validation_status`
(`VALID|INVALID|PENDING_VALIDATION`), `validation_violations`, `created_at`. Unique
partial index `uq_provider_mapping_active (provider, provider_instrument_id) WHERE
effective_to IS NULL` enforces exactly one active mapping per provider token at a
time.

`mapping_sync_log`: append-only `sync_version BIGSERIAL PK` log of every mapping
mutation, used for Java↔Rust full-snapshot/delta sync.

### 1.7 `exchange_instruments` / `derivative_contracts` / `instrument_master_versions` — Kite-native instrument master

Defined in `V1` (`instrument_master_versions`, `exchange_instruments` base) and
`V3__instrument_master.sql` (`derivative_contracts`, plus supporting indexes).

`instrument_master_versions`: `version_id UUID PK`, `version_number BIGSERIAL UNIQUE`,
`source_url`, `total_records`/`equity_count`/`derivative_count`,
`checksum_sha256`, `status`, `download_duration_ms`/`parse_duration_ms`,
`activated_at`, `created_at`.

`exchange_instruments`: composite PK `(instrument_token, version_id)`,
`exchange_token`, `trading_symbol`, `name`, `last_price`, `tick_size` (default
`0.05`), `lot_size` (default `1`), `instrument_type`, `segment`, `exchange`,
`is_active`. Indexes: `exchange_instruments_version_symbol_idx
(version_id, trading_symbol)`, `exchange_instruments_token_idx (instrument_token)`,
plus V7's partial backfill-discovery indexes
`exchange_indices_backfill_symbol_idx`/`exchange_indices_backfill_name_idx`
(`WHERE instrument_type='INDEX'`, `upper(trading_symbol|name)`).

`derivative_contracts`: composite PK `(version_id, instrument_token)`,
`underlying`, `expiry_date`, `strike_price`, `option_type`, `lot_size` (default
`1`), `tick_size`, `contract_type`, `trading_symbol`, `exchange`. Index:
`derivative_contracts_version_underlying_expiry_idx` and V7's
`derivative_contracts_backfill_discovery_idx (upper(underlying), expiry_date,
strike_price, option_type, instrument_token, version_id)` (backfill-discovery
optimization).

### 1.8 `exchange_holidays` / `special_trading_sessions` — exchange calendar (already implemented)

Defined in `V1`; altered in `V4__auth_subscriptions_and_calendar.sql`.

`exchange_holidays`: `holiday_date DATE PK`, `description VARCHAR(128) NOT NULL`,
`affected_segments TEXT[] NOT NULL`, `is_clearing_only BOOLEAN DEFAULT FALSE`.

`special_trading_sessions`: `session_date DATE PK`, `pre_open_start TIME` (made
nullable in V4), `trading_start`/`trading_end TIME NOT NULL`, `reason VARCHAR(256)`
(made nullable in V4), `affected_segments TEXT[] NOT NULL`.

This is the table `TradingDayCalculator` consults for both live gap-recovery and
historical backfill's calendar-aware missing-interval detection
(`S1_PHASE_6_HISTORICAL_INGESTION.md` §3.3) — the PDF's "NSE/BSE exchange holiday
calendar" requirement (§6.2 of `HISTORICAL_TARGET_ARCHITECTURE.md`) is already
satisfied here.

### 1.9 `market_ticks` — raw tick hypertable (live, with historical-adjacent columns)

Defined in `V1`; altered in `V2`, `V9__persist_aggregate_order_quantities.sql`,
`V12__tick_canonical_identity_and_retention.sql`.

Key columns: `tick_id UUID`, `time TIMESTAMPTZ`, `system_ingress_time TIMESTAMPTZ`,
`instrument_token BIGINT`, `last_price NUMERIC(18,6)` (widened V2),
`last_traded_quantity`, `volume_traded`, `average_traded_price NUMERIC(18,6)`
(widened V2), `open_interest`, `open_interest_day_high`, `open_interest_day_low`,
`exchange_timestamp`, `market_depth JSONB` (top-5 bid/ask per Kite full-mode packet),
`total_buy_quantity`/`total_sell_quantity INTEGER` (V9), `canonical_instrument_id UUID`
nullable, no FK (V12 — deliberate, hot-path write latency reason documented inline).
PK `(time, instrument_token, tick_id)`. Hypertable on `time`; compression enabled
(V2); **90-day retention policy** added in V12
(`add_retention_policy('market_ticks', INTERVAL '90 days')`) — meaning raw ticks are
**not** a durable long-term historical record; `market_candles_1m` is.

### 1.10 Candle-correction audit (`candle_corrections`)

Defined in `V2`: `id UUID PK`, `instrument_token BIGINT CHECK(>0)`, `bucket_start
TIMESTAMPTZ`, `timeframe VARCHAR(8)`, `old_close`/`new_close NUMERIC(18,6)`,
`reason TEXT`, `applied_at TIMESTAMPTZ`. Index:
`candle_corrections_token_bucket_idx (instrument_token, bucket_start DESC)`.

### 1.11 Supporting operational tables (recovery/reconciliation, not historical-specific but referenced for completeness)

`V5__recovery_and_reconciliation.sql`: `stream_checkpoints`, `data_gap_records`,
`eod_reconciliation_reports` — these back **live-ingestion** gap recovery and EOD
reconciliation, distinct from the historical-backfill job/chunk tables in §1.2–1.3,
and are listed here only to avoid confusing the two systems.

## 2. Schema Gaps Identified From PDF Requirements

**All items in this section are RECOMMENDED / proposed only.** No migration has been
written or executed. Each proposal states the PDF section driving the need and is
scoped strictly to S1's historical-ingestion ownership — i.e., as **raw data capture**
that Service 2/Service 3 would consume, never as a table for storing S1-computed
pricing/IV/Greeks/analytics (which remain out of scope per
`HISTORICAL_TARGET_ARCHITECTURE.md` §6.1).

### 2.1 RECOMMENDED — `historical_option_chain_snapshots` (bid/ask + OI depth for IV-engine input)

**Driving PDF section:** p.18 ("Top-5 Bid/Ask" in the Market Data Processing Engine's
input), p.22–24 (IV Engine consumes `Vmkt` bid/ask/mid/LTP — these have to come from
*somewhere* historically if S2 ever needs to backtest/calibrate against historical
option chains).

**Gap:** `market_candles_1m` stores only OHLCV+OI per bucket; there is no historical
retention of bid/ask or full order-book depth for options strikes. Live ticks do
retain `market_depth JSONB`, but with a 90-day retention policy (V12) — meaning
historical bid/ask depth older than 90 days is already lost even for live-captured
data, and the historical-backfill path (Kite/Dhan historical REST APIs) does not
return bid/ask depth at all today (both providers' historical candle endpoints are
OHLCV-only).

**Proposed table:**

```
CREATE TABLE historical_option_chain_snapshots (
    snapshot_time       TIMESTAMPTZ NOT NULL,
    canonical_instrument_id UUID NOT NULL,
    bid_price           NUMERIC(18,6),
    ask_price           NUMERIC(18,6),
    bid_quantity        BIGINT,
    ask_quantity        BIGINT,
    last_traded_price   NUMERIC(18,6),
    open_interest       BIGINT,
    data_source         VARCHAR(16) NOT NULL DEFAULT 'LIVE_RETAINED',
    PRIMARY KEY (snapshot_time, canonical_instrument_id)
);
SELECT create_hypertable('historical_option_chain_snapshots', 'snapshot_time');
```

**Rationale:** keyed by the already-existing `canonical_instrument_id` (no new
identity system needed); `data_source` distinguishes a long-retention copy of live
`market_depth` data from any future provider that might offer historical depth
directly. This is explicitly a *capture* proposal (raw bid/ask/OI), not a surface/IV
calculation — those stay in Service 2.

### 2.2 RECOMMENDED — `india_vix_history` (dedicated India VIX historical table)

**Driving PDF section:** p.9, p.12 (§4.2 "India VIX Computation Methodology"), p.24
(India VIX cited as a standing market reference).

**Gap:** no dedicated table exists. India VIX is itself an NSE-published index value
(not something S1 computes) and could in principle already flow through
`exchange_instruments`/`market_candles_1m` if its instrument token is onboarded as a
normal `INDEX`-segment instrument — but this has not been verified as actually
configured/backfilled in this repository during this review.

**Proposed table (if the generic instrument path is not already sufficient):**

```
CREATE TABLE india_vix_history (
    trading_date    DATE NOT NULL PRIMARY KEY,
    open_value      NUMERIC(10,4) NOT NULL,
    high_value      NUMERIC(10,4) NOT NULL,
    low_value       NUMERIC(10,4) NOT NULL,
    close_value     NUMERIC(10,4) NOT NULL,
    source          VARCHAR(32) NOT NULL DEFAULT 'NSE_PUBLISHED',
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

**Rationale:** a narrow, explicit reference table avoids ambiguity about whether
"India VIX is just another instrument" is actually true operationally; cheap to
backfill from NSE's published historical VIX CSV once a provider/source is chosen.
First recommended action before building this table: confirm (in a future phase, not
this one) whether India VIX is already onboarded via the existing generic instrument
path, to avoid a duplicate/competing source of truth.

### 2.3 RECOMMENDED — `risk_free_rate_reference` (91-day T-Bill / MIBOR-OIS curve)

**Driving PDF section:** p.6 ("continuously compounded annual risk-free interest rate
... proxied in India by the 91-day Government of India Treasury Bill yield or FBIL
MIBOR-OIS curve"), used throughout pricing/Greeks formulas (p.6–20).

**Gap:** no risk-free-rate table exists anywhere in the schema today.

**Proposed table:**

```
CREATE TABLE risk_free_rate_reference (
    effective_date   DATE NOT NULL,
    tenor_days       INTEGER NOT NULL,
    rate_pct         NUMERIC(8,5) NOT NULL,
    source           VARCHAR(32) NOT NULL,  -- e.g. 'FBIL_TBILL_91D', 'FBIL_MIBOR_OIS'
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (effective_date, tenor_days, source)
);
```

**Rationale:** this is external reference-data ingestion, arguably still within S1's
"ingestion" charter (it is not a pricing computation, just a published rate time
series), while Service 2 is the actual consumer for discounting/pricing. Storing it
in S1 avoids every downstream service independently scraping the same FBIL/RBI
publication.

### 2.4 RECOMMENDED — `dividend_corporate_actions` (dividend yield / ex-dividend dates)

**Driving PDF section:** p.3 ("ex-dividend dates of heavy-weight NIFTY constituents"),
p.6 (CRR binomial tree for discrete dividend drops), p.7 (futures basis distortion
from dividends).

**Gap:** no corporate-action/dividend table exists.

**Proposed table:**

```
CREATE TABLE dividend_corporate_actions (
    canonical_instrument_id UUID NOT NULL,
    ex_date            DATE NOT NULL,
    action_type         VARCHAR(16) NOT NULL, -- 'DIVIDEND','BONUS','SPLIT'
    dividend_amount      NUMERIC(12,4),
    ratio_numerator      INTEGER,
    ratio_denominator    INTEGER,
    source               VARCHAR(32) NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (canonical_instrument_id, ex_date, action_type)
);
```

**Rationale:** keyed by the existing canonical identity; raw corporate-action capture
is a market-data-adjacent concern, distinct from computing the continuous dividend
yield `q` used in BSM pricing (which stays with Service 2).

### 2.5 RECOMMENDED — `historical_futures_basis` (F vs S discount/premium series)

**Driving PDF section:** p.7 ("Futures trade at a steep discount to spot (F < S due to
upcoming constituent dividends or aggressive...)").

**Gap:** S1 already stores both spot/index and futures OHLC candles (via
`canonical_instruments`/`derivative_contracts`), but there is no derived/stored basis
series.

**Proposed approach:** rather than a new base table, this is better expressed as a
**materialized view** (not a raw-capture table) joining `market_candles_1m` for the
underlying index against the corresponding `FUTURE`-class
`canonical_instruments` row's candles at matching buckets:

```
CREATE MATERIALIZED VIEW historical_futures_basis AS
SELECT f.bucket, f.instrument_token AS futures_token, s.instrument_token AS spot_token,
       f.close_price - s.close_price AS basis
FROM market_candles_1m f
JOIN canonical_instruments cf ON cf.canonical_instrument_id = f.instrument_token -- illustrative join key
JOIN market_candles_1m s ON s.bucket = f.bucket
WHERE cf.instrument_class = 'FUTURE';
```

**Rationale:** flagged as RECOMMENDED but lower-priority than §2.1/2.3/2.4 — the raw
inputs (spot and futures OHLC) already exist; this is closer to a derived analytics
artifact S2 could compute itself from existing S1 data without any schema change at
all. Included here only because the PDF explicitly calls out futures basis as a
data-capture-adjacent need.

## 3. Top-priority gaps (ranked)

1. **Historical option-chain bid/ask/OI depth (§2.1)** — highest priority: without it,
   Service 2 cannot backtest/calibrate IV or volatility-surface models against
   historical option chains at all (only OHLCV candles exist today), and the current
   90-day live-tick retention means even recently-captured depth data is being lost.
2. **Risk-free rate reference curve (§2.3)** — every pricing/Greeks formula in the PDF
   depends on `r`; there is currently no historical source of truth for it anywhere
   in this platform's schema.
3. **Dividend / corporate-action history (§2.4)** — required for correct discrete-
   dividend-adjusted pricing (CRR tree) and for explaining futures-basis moves; also
   completely absent today.

India VIX history (§2.2) and futures basis (§2.5) are lower priority: VIX may already
be reachable via the existing generic instrument path (needs confirmation, not a new
table, as a first step), and futures basis is derivable from data S1 already has.
