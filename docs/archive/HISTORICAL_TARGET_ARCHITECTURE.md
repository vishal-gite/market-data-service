# Historical Data Subsystem — Target Architecture (Service 1)

**Status of this document:** NEW. No prior `HISTORICAL_TARGET_ARCHITECTURE.md` existed
in this repository before this pass (verified via `view`/`glob` before writing). This
document is **documentation-only** — no source code was changed to produce it.

**Scope boundary (binding):** Service 1 (this repository) owns market data
**ingestion, normalization, quality, ordering, candle aggregation, historical
backfill/ingestion, and market-data publishing** for NSE/BSE equity, index, futures,
and options instruments. It does **not** own pricing, implied volatility, Greeks,
volatility-surface modelling, options analytics (GEX/Max Pain/IVR/IVP), strategy
evaluation, or portfolio risk — those are Service 2 (Analytics) and Service 3 (Feature
Engineering), separate repositories not present in this checkout. Every claim in this
document that originates from the 29-page options-pricing specification PDF
(`options_spec_extracted.txt`) is explicitly scoped against this boundary in
§6 below and is never asserted as something this repository already implements unless
independently confirmed against actual S1 source/docs.

## Six-label classification system used throughout this document

| Label | Meaning |
|---|---|
| **IMPLEMENTED AND VERIFIED** | Present in S1 source/tests/docs today, confirmed by direct inspection of code, migrations, or a phase doc reporting real test/infra evidence. |
| **PARTIALLY IMPLEMENTED** | Some of the capability exists in S1 today; a material part is missing or deactivated. |
| **NOT IMPLEMENTED** | No S1 code or schema exists for the capability today. |
| **BLOCKED BY EXTERNAL DEPENDENCY** | S1 code exists and is tested against real local infrastructure, but end-to-end acceptance against a live, authorized provider feed cannot be demonstrated in this environment (no broker credentials/sandbox). |
| **OUT OF SCOPE FOR SERVICE 1** | Described in the PDF or elsewhere, but belongs to Service 2/Service 3's ownership per the boundary above; S1 should not implement it, only produce/pass through the raw data it depends on. |
| **RECOMMENDED** | A requirement sourced only from the PDF specification (a cross-service requirements document, not proof of S1 implementation) that falls within S1's historical-ingestion ownership and is proposed for a future S1 phase. Never implies current implementation. |

## 1. Component diagram (target state, as currently evidenced)

```mermaid
flowchart TB
    subgraph Providers["Provider REST APIs (historical)"]
        Kite["Kite Connect Historical REST"]
        Dhan["DhanHQ v2 Historical REST"]
    end

    subgraph S1Historical["Service 1 — historical/* package (IMPLEMENTED AND VERIFIED)"]
        Controller["HistoricalController (REST API)\ndiscover/trigger/status/resume/\nfailures/coverage/candles/cancel/reconciliation"]
        ServiceImpl["HistoricalDataServiceImpl"]
        Engine["MultiInstrumentBackfillEngine\n(job discovery/submission)"]
        Coordinator["BackfillTaskCoordinator\n(dedicated ExecutorService,\nsemaphore backpressure,\nresume-from-checkpoint,\ncooperative cancellation)"]
        Worker["BackfillWorker\n(fetch -> validate -> persist -> audit\nper chunk)"]
        Chunker["HistoricalDateChunker /\nDateWindowValidator"]
        KiteClient["KiteHistoricalClientImpl\n(HistoricalRateLimiter)"]
        DhanClient["DhanHistoricalClient\n(DhanRequestRateLimiter)"]
        Repo["JdbcHistoricalBackfillRepository\n(jobs, chunk audit, cancel, upsert)"]
        Housekeeping["HistoricalBackfillHousekeepingScheduler\n(startup + periodic auto-resume)"]
    end

    subgraph Persistence["PostgreSQL / TimescaleDB"]
        Candles["market_candles_1m\n(data_source=HISTORICAL|LIVE)"]
        Jobs["historical_backfill_jobs /\nhistorical_chunk_executions"]
        Manifests["archive_manifests"]
        Canonical["canonical_instruments /\nprovider_instrument_mappings"]
    end

    subgraph Archive["Historical archive publish path (IMPLEMENTED AND VERIFIED)"]
        Publisher["HistoricalArchiveEventPublisher\n(fire-and-forget, after\nTimescaleDB write commits)"]
        Spooler["HistoricalArchiveSpooler /\nHistoricalArchiveSpoolReplayEngine\n(on Kafka-send failure)"]
        KafkaArchive["Kafka: marketdata.historical.archive\n(+ .dlq)"]
    end

    subgraph DataLake["flink-datalake/ standalone module (IMPLEMENTED AND VERIFIED,\nlocal infra; live source BLOCKED)"]
        FlinkJob["DataLakeArchiveJob\n(KafkaSource -> RecordRouter ->\nwatermark -> Iceberg FlinkSink + DLQ)"]
        Iceberg["Iceberg table historical.candles\n(JdbcCatalog, Postgres-backed,\nday-partitioned on bucket_start_time)"]
        Parquet["Parquet files -> Garage\n(S3-compatible object store)"]
    end

    subgraph Downstream["S2 / S3 consumption (out of this repo)"]
        S2["Service 2 — Analytics\n(pricing/IV/Greeks/vol-surface/\nanalytics/strategy/risk)"]
        S3["Service 3 — Feature Engineering"]
    end

    Kite --> KiteClient
    Dhan --> DhanClient
    Controller --> ServiceImpl --> Engine --> Coordinator --> Worker
    Worker --> Chunker
    Worker --> KiteClient
    Worker --> DhanClient
    Worker -->|"durable write first"| Repo --> Candles
    Repo --> Jobs
    Worker -->|"after TimescaleDB commit,\nnever before"| Publisher --> KafkaArchive
    Publisher -.->|"on publish failure"| Spooler -.-> KafkaArchive
    KafkaArchive --> FlinkJob --> Iceberg --> Parquet
    FlinkJob --> Manifests
    Worker --> Canonical
    Housekeeping --> Coordinator
    Candles --> S2
    Candles --> S3
    Parquet -.->|"future analytical/backtest reads"| S2
    Parquet -.-> S3
```

## 2. Data flow (provider REST → chunking → validation → persistence → S2/S3 publishing)

1. **Discovery / scheduling** — `HistoricalController` exposes discover/trigger
   endpoints; `MultiInstrumentBackfillEngine` creates `historical_backfill_jobs` rows
   for requested instrument/date-range combinations. IMPLEMENTED AND VERIFIED
   (`S1_PHASE_6_HISTORICAL_INGESTION.md` §1–2).
2. **Chunking** — `HistoricalDateChunker`/`DateWindowValidator` split a job's date
   range into provider-safe request windows and validate window shape before
   dispatch. IMPLEMENTED AND VERIFIED.
3. **Fetch** — `BackfillTaskCoordinator` runs chunks on a dedicated `ExecutorService`
   (isolated from the live WebSocket pipeline's thread pools), bounded by a semaphore
   and resumable from `historical_chunk_executions`. `BackfillWorker` calls
   `KiteHistoricalClientImpl` or `DhanHistoricalClient` (selected by
   `marketdata.provider.historical-selection`; only one provider active at a time).
   IMPLEMENTED AND VERIFIED.
4. **Validation** — `HistoricalCandleRecord`'s canonical constructor rejects invalid
   OHLC, negative volume/OI, and duplicate timestamps at a single enforcement point
   shared by every provider/call-site. `BackfillWorker.isUnexplainedGap()` consults
   `TradingDayCalculator` (NSE_FNO/NSE_EQUITY) before flagging a missing-candle
   warning, so weekends/holidays are not false-flagged. IMPLEMENTED AND VERIFIED.
5. **Persistence** — `JdbcHistoricalBackfillRepository.batchUpsertHistoricalCandles`
   writes to `market_candles_1m` with `data_source='HISTORICAL'`, using
   LIVE-vs-HISTORICAL upsert precedence so a live tick-derived candle is never
   silently overwritten by a later backfill. This write **must complete before** any
   archive-publish attempt (verified ordering guarantee, Phase 7 §"G2 update").
   IMPLEMENTED AND VERIFIED.
6. **Canonical identity** — every job/chunk/candle is keyed consistently with the
   live pipeline's `canonical_instruments`/`provider_instrument_mappings` tables (V11),
   so S2/S3 consume one stable identity regardless of originating provider.
   IMPLEMENTED AND VERIFIED (PARTIALLY — see §4 nuance on `market_ticks` FK-less
   enrichment, which does not apply to historical candles).
7. **Reconciliation / audit** — `BackfillAuditRecord` (populated, Phase 6) reports
   requested/succeeded/failed/pending chunk counts and rejected-chunk reasons via
   `GET /jobs/{id}/reconciliation`, derived from existing job/chunk tables — no
   parallel bookkeeping. IMPLEMENTED AND VERIFIED.
8. **Archive publish (to the lakehouse path)** — after the TimescaleDB write commits,
   `HistoricalArchiveEventPublisher` asynchronously publishes a
   `HistoricalArchiveRecord` to Kafka topic `marketdata.historical.archive`; on
   Kafka-send failure, `HistoricalArchiveSpooler` durably appends to an fsync'd spool
   file and `HistoricalArchiveSpoolReplayEngine` (default 60s) replays it, only
   deleting after a genuine ack. IMPLEMENTED AND VERIFIED.
9. **S2/S3 publishing (market-data, not lakehouse)** — `market_candles_1m` rows and
   the existing Kafka candle topics are the live contract S2/S3 already consume
   (unchanged by historical ingestion); this is the "market-data publishing" S1 owns.
   IMPLEMENTED AND VERIFIED (`S1_FINAL_ARCHITECTURE.md` §10 — contracts preserved).

## 3. Flink / Iceberg / Parquet lakehouse path — actual current status

**Do not trust `S1_FINAL_ARCHITECTURE.md` §7/§9 in isolation** — that document's "Flink
/ Iceberg (NOT IMPLEMENTED)" statement is now **stale**. It predates
`S1_PHASE_7_DATA_LAKE.md`, which supersedes it with direct evidence. This document
treats `S1_PHASE_7_DATA_LAKE.md` as the current ground truth and flags the
inconsistency for a future documentation-hygiene pass (not actioned here, as this is a
documentation-only task with a narrower deliverable scope).

Per `S1_PHASE_7_DATA_LAKE.md` (status: **COMPLETE**, with one explicitly BLOCKED
acceptance criterion):

| Element | Status | Evidence |
|---|---|---|
| `flink-datalake/` standalone Maven module | IMPLEMENTED AND VERIFIED | Independently versioned module; 15/15 tests passing (unit + Iceberg catalog + genuine Flink `MiniClusterExtension` integration test). |
| Kafka → Flink consumption | IMPLEMENTED AND VERIFIED | Confirmed via JobManager REST API (`state: RUNNING`) against a real 2-slot Flink cluster in a live Docker-Compose run. |
| Independent re-validation inside Flink (`ArchiveRecordValidator`/`RecordRouter`) | IMPLEMENTED AND VERIFIED | Never trusts the Kafka producer; invalid records routed to a DLQ side-output with raw bytes preserved. 9 tests. |
| Parquet file generation | IMPLEMENTED AND VERIFIED | Verified `PAR1` magic header/footer, full `decimal128(18,4)`/`timestamp[us,tz=UTC]` typed schema, byte-for-byte readback via `pyarrow`. |
| Iceberg catalog (`JdbcCatalog`, Postgres-backed) + table `historical.candles` | IMPLEMENTED AND VERIFIED | Real Postgres `iceberg_catalog` database (separate from `market_data_db`/Flyway history); idempotent namespace/table bootstrap; day-level partition on `bucket_start_time` (chosen to avoid small-file explosion). |
| Garage (S3-compatible object store) | IMPLEMENTED AND VERIFIED | Files confirmed via `aws s3 ls`/`cp` against the live Garage endpoint; replication factor 1 is a **development topology only**, not production HA. |
| Exactly-once checkpointing / bounded restart strategy | IMPLEMENTED AND VERIFIED | 60s default checkpoint interval, 5 retries / 30s delay. |
| DLQ for malformed records | IMPLEMENTED AND VERIFIED | Confirmed routed with original bytes preserved, not dropped. |
| Automated compaction (`RewriteDataFilesAction`) | NOT IMPLEMENTED | Explicitly deferred — no production write-volume evidence yet justifies it (re-verified, "NO CHANGE" decision in a later remediation pass, to avoid speculative infrastructure). |
| Live tick archival (only historical backfill archives today) | NOT IMPLEMENTED | `HistoricalArchiveEventPublisher` is wired only into the backfill path, by design — archiving live ticks was never requested and has a different volume/dedup profile. |
| Live, authorized end-to-end acceptance (real Kite/Dhan historical API call → Garage-stored Parquet) | **BLOCKED BY EXTERNAL DEPENDENCY** | No live broker credentials/sandbox access exist in this environment; the demonstrated run used a directly-produced, schema-identical Kafka record standing in for `BackfillWorker`'s real output. |

**Isolation from the live pipeline:** confirmed at two levels — (a) historical backfill
itself runs on a dedicated `ExecutorService`, separate from live WebSocket ingestion
threads; (b) the Flink/Iceberg/Garage pipeline is a downstream, asynchronous consumer
of a Kafka topic fed only by the historical path; if Flink/Garage/Iceberg are down,
neither live ingestion nor historical backfill persistence is affected (TimescaleDB
write always happens first and independently).

## 4. Canonical instrument identity usage

- `canonical_instruments` (provider-agnostic) and `provider_instrument_mappings`
  (versioned provider → canonical mapping, never deleted/overwritten — superseded
  rows get `effective_to` set and a new version is inserted) are the platform-wide
  stable identity (Flyway `V11__canonical_instrument_mapping.sql`). IMPLEMENTED AND
  VERIFIED.
- Historical backfill jobs, chunks, and persisted candles are keyed consistently with
  this identity system, matching the live pipeline (`S1_PHASE_6_HISTORICAL_INGESTION.md`
  §1). IMPLEMENTED AND VERIFIED.
- `market_ticks.canonical_instrument_id` (Flyway `V12`) is deliberately **nullable with
  no FK** — a best-effort enrichment column on the high-volume live-tick hot path, not
  a hard relational invariant; this nuance is specific to live ticks, not historical
  candles. Documented here so it is not mistaken for an identity gap in the historical
  path.

## 5. Dhan / Kite provider abstraction

- `HistoricalMarketDataProvider` is the generic contract; `KiteHistoricalClientImpl`
  and `DhanHistoricalClient` both implement it, selected at runtime via
  `@ConditionalOnProperty(marketdata.provider.historical-selection)`. IMPLEMENTED AND
  VERIFIED.
- Only **one** historical provider is active platform-wide at a time (not concurrent
  multi-provider backfill) — an intentional, documented architectural constraint, not
  a gap (`S1_PHASE_6_HISTORICAL_INGESTION.md` §2, §6). Dhan is currently
  **deactivated by operator policy** even though implemented
  (`S1_PROVIDER_CAPABILITY_MATRIX.md`).
- Provider-specific rate limiting is isolated per provider (`HistoricalRateLimiter`
  for Kite, `DhanRequestRateLimiter` for Dhan) — verified each is injected into
  exactly one client. IMPLEMENTED AND VERIFIED.
- Angel One has **no historical (or live) code at all** — NOT IMPLEMENTED
  (`S1_PROVIDER_CAPABILITY_MATRIX.md`).

## 6. PDF Specification Requirements Relevant to Service 1

**Source:** `options_spec_extracted.txt` (29-page "Indian Options Pricing, Analytics &
Strategy Engine — Technical Reference" PDF). This PDF specifies a cross-service
monolith spanning market data ingestion through options strategy/risk management. It
is a **requirements/specification source for the whole 3-service platform**, not
evidence that Service 1 implements anything in it. Every row below is classified using
the six-label system in the header of this document; PDF-sourced rows are never
labeled IMPLEMENTED/VERIFIED.

### 6.1 Mapping of the PDF's "8 Core Calculation Components" (p.18–20) to service ownership

| # | PDF component (p.18–20) | Owning service | Rationale |
|---|---|---|---|
| 1 | Market Data Processing Engine (binary tick decode, Microprice/OBI, publish to Kafka/Redis) | **Service 1** (this repo) | Tick ingestion/normalization/publishing is exactly S1's charter. Microprice/OBI are order-book-derived microstructure metrics; S1 may optionally compute/pass through raw top-5 bid/ask so a consumer can derive them (see §6.2), but the metric computation itself belongs with the consuming analytics layer unless S1 already publishes it today (not found in S1 source during this pass — treat as RECOMMENDED, not implemented). |
| 2 | Options Pricing Engine (Black-76/BSM theoretical pricing, forward extraction) | **OUT OF SCOPE FOR SERVICE 1** — Service 2 (Analytics) | Pricing models consume S1's market data; S1 does not compute theoretical prices. |
| 3 | Implied Volatility Engine (Newton-Raphson/Brent-Dekker solvers) | **OUT OF SCOPE FOR SERVICE 1** — Service 2 | IV solving is an analytics computation over option premiums S1 only captures/stores raw. |
| 4 | Greeks Calculation Engine (Δ, Γ, Θ, ν, ρ, Vanna, Volga, Charm) | **OUT OF SCOPE FOR SERVICE 1** — Service 2 | Derivative-sensitivity calculations, not market data. |
| 5 | Volatility Surface Engine (SVI calibration, skew/kurtosis) | **OUT OF SCOPE FOR SERVICE 1** — Service 2 | Surface modelling is an analytics function; S1 may need to persist enough historical option-chain granularity (strike/expiry/bid/ask/OI) for S2 to calibrate against later (see §6.2), but does not calibrate anything itself. |
| 6 | Options Analytics Engine (HV estimators, IVR/IVP, PCR, Max Pain, GEX) | **OUT OF SCOPE FOR SERVICE 1** — Service 2 | Consumes historical OHLCV + option-chain OI/Greeks that S1 should provide as raw historical records; the analytics computation itself is S2's. |
| 7 | Strategy Engine | **OUT OF SCOPE FOR SERVICE 1** — Service 3 / Service 2 boundary (per task's stated boundary, Strategy Engine sits with Service 2/3, not S1) | Portfolio/strategy construction and ranking is not market data. |
| 8 | Risk Calculation Engine (portfolio Greeks, SPAN stress, kill-switches) | **OUT OF SCOPE FOR SERVICE 1** | Portfolio risk management is not market data ingestion. |

Component 1 is the only one with direct S1 ownership; components 2–8 are explicitly
flagged **OUT OF SCOPE FOR SERVICE 1** and are documented here purely as *consumer
context* — i.e., so S1's historical-ingestion target architecture captures the raw
inputs (§6.2) those downstream engines will need, without S1 ever computing the
derived analytics itself.

### 6.2 PDF-described data-capture requirements evaluated against S1's historical-ingestion target architecture

| PDF requirement | PDF citation (page) | Falls within S1 historical-ingestion scope? | Classification |
|---|---|---|---|
| Raw OHLC candle capture (per-instrument, multi-timeframe) | p.11 (HV estimators consume "TimescaleDB OHLCV bars"), p.18 | Yes — this is exactly `market_candles_1m` + historical backfill | IMPLEMENTED AND VERIFIED (already in S1 today, `market_candles_1m`, Flyway V1/V2/V7) |
| Open Interest (OI) per instrument/strike, historical time series | p.18 ("full option chain OI"), p.24 (`OI=4,820,000`) | Yes — OI is already a captured field on both live ticks and historical candles | IMPLEMENTED AND VERIFIED (`market_candles_1m.open_interest`, `market_ticks.open_interest`) — but only at **candle-bucket granularity**, not full tick-level OI time series for every strike; finer-grained historical OI snapshot retention is RECOMMENDED (see Deliverable E, schema gap) |
| Top-of-book bid/ask (Bid1/Ask1) at tick time | p.18 (Market Data Processing Engine input), p.24 example trace | Yes — live ticks already carry `market_depth JSONB` (top-5 levels per Kite full-mode packet) | IMPLEMENTED AND VERIFIED for **live** ticks (`market_ticks.market_depth`); **NOT IMPLEMENTED** for historical bid/ask — `HistoricalCandleRecord`/`market_candles_1m` do not retain bid/ask, only OHLC+volume+OI. RECOMMENDED as a schema addition for historical depth snapshots (Deliverable E) |
| Dividend yield / ex-dividend dates for underlying constituents | p.3 ("yield or ex-dividend dates of heavy-weight NIFTY constituents"), p.6 (discrete dividend CRR tree) | Partially — S1 could capture raw corporate-action/dividend data as part of its instrument-master/historical ingestion scope, but computing the *dividend yield q* used in pricing is Service 2's job | RECOMMENDED — S1 has **no dividend/corporate-action table today** (verified: no such table in any Flyway migration). Proposed as a schema addition in Deliverable E |
| Risk-free rate reference (91-day T-Bill yield / FBIL MIBOR-OIS curve) | p.6 ("91-day Government of India Treasury Bill yield or FBIL MIBOR-OIS curve") | Partially — S1 could ingest/store this as a reference-data time series (it is external market data, arguably within S1's "ingestion" charter), while Service 2 consumes it for pricing | RECOMMENDED — **no risk-free-rate table exists today**. Proposed in Deliverable E |
| India VIX historical values | p.9 ("India VIX"), p.12 (§4.2 computation methodology) | Yes for raw historical capture (India VIX is itself a tradeable/quotable NSE index with its own instrument token) — computing it is NSE's/Service 2's job, but S1 should be able to backfill/store its published historical values like any other index | RECOMMENDED — **no dedicated India VIX history table exists today**; it could in principle flow through the existing generic `exchange_instruments`/`market_candles_1m` path if NIFTY VIX's token is onboarded as an INDEX instrument, but this has not been verified as done. Proposed in Deliverable E as an explicit gap to confirm/close |
| NSE/BSE exchange holiday calendar, trading-day calculations | p.1 ("Tuesday is a holiday, expiry shifts..."), p.21 ("holiday bitmaps") | Yes — directly within S1 scope and **already implemented** | IMPLEMENTED AND VERIFIED — `exchange_holidays` and `special_trading_sessions` tables exist (Flyway V1/V4), consumed by `TradingDayCalculator` for both live gap-recovery and historical backfill's calendar-aware gap detection (Phase 6 §2) |
| Futures basis (F vs S discount/premium) historical series | p.7 ("Futures trade at a steep discount to spot") | Partially — S1 already stores futures candles (via `derivative_contracts`/`canonical_instruments` with `instrument_class='FUTURE'`); deriving/storing a *basis time series* (F−S per timestamp) is a derived analytics artifact | RECOMMENDED — raw futures OHLC is captured; a derived basis column/table is not, and should arguably live in S2, not S1, with S1 only providing the raw spot+futures candles it already has |
| 184-byte Kite Full Mode packet fields (LTP, Volume, OI, Top-5 Bid/Ask) for options chain | p.18 | Yes — this is the live tick ingestion S1 already does | IMPLEMENTED AND VERIFIED for live ticks; historical equivalent (full option-chain bid/ask depth backfill) is NOT IMPLEMENTED — see the bid/ask row above |

## 7. Summary

Service 1's historical-ingestion target architecture (REST backfill → chunking →
validation → TimescaleDB persistence → Kafka archive publish → Flink/Iceberg/Parquet
lakehouse) is substantially **implemented and verified against real local
infrastructure**, with only live-provider-credential acceptance remaining
**BLOCKED**. The PDF specification's 8-component monolith is a cross-service
requirements source; only its Market Data Processing Engine component maps to S1, and
even then only partially (raw tick/OHLC/OI capture is implemented; historical bid/ask
depth, dividend, risk-free-rate, and India-VIX-history retention are RECOMMENDED gaps,
detailed with concrete schema proposals in `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md`).
Pricing, IV, Greeks, volatility-surface, analytics, strategy, and risk components are
explicitly out of scope for S1 and must not be implemented here.
