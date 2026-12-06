# Functional Requirements

Grounded in what S1 actually implements (see
[`IMPLEMENTATION_STATUS.md`](IMPLEMENTATION_STATUS.md) for verification status
per item). Requirement IDs (`FR-xx`) are referenced from
[`REQUIREMENTS_TRACEABILITY.md`](REQUIREMENTS_TRACEABILITY.md).

| ID | Requirement |
|---|---|
| FR-01 | Connect to broker WebSocket feeds (Kite Connect live; DhanHQ/Angel One implemented) and decode binary tick packets. |
| FR-02 | Resolve each tick's instrument to a canonical instrument identity using point-in-time provider→canonical mappings; explicitly classify unresolved/ambiguous mappings rather than guessing. |
| FR-03 | Detect and drop duplicate ticks; handle out-of-order/late ticks without silently corrupting ordering. |
| FR-04 | Validate data quality (e.g., price/volume sanity) before publication; quarantine invalid records rather than publishing them. |
| FR-05 | Aggregate ticks into 1-minute OHLCV+OI candles in-memory, flushed on session/interval boundaries. |
| FR-06 | Derive additional candle timeframes (3m/5m/10m/15m/30m/1h/1d) from 1-minute candles, session-aware (anchored at session open, not epoch). |
| FR-07 | Apply corrections to previously published candles when late/revised data arrives, selecting a single authoritative version deterministically. |
| FR-08 | Publish normalized ticks, candles, and corrections to Kafka with defined event contracts. |
| FR-09 | Persist operational tick/candle data to TimescaleDB; cache latest quotes in Redis. |
| FR-10 | Ingest historical market data from broker REST APIs (backfill), with checkpointing, retry, resume, and coverage tracking. |
| FR-11 | Archive normalized market data into an Iceberg/Parquet data lake (Garage object storage) via a streaming Flink job. |
| FR-12 | Reconcile corrections against already-archived lake data (stale-partition detection, reprocessing, atomic replacement). |
| FR-13 | Assemble versioned, multi-instrument "research datasets" with deterministic content hashing and no-op-refresh detection. |
| FR-14 | Publish research dataset revision events to Kafka and expose discovery/metadata/coverage/quality REST APIs. |
| FR-15 | Serve bounded, snapshot-pinned historical OHLCV/OI queries via REST, honoring a specific dataset revision rather than silently substituting latest data. |
| FR-16 | Support asynchronous bulk Parquet export of a dataset revision to Garage with a secure (presigned-URL) download mechanism. |
| FR-17 | Expose lineage (dataset → constituent → source job → snapshot) and processing observability metrics. |
| FR-18 | Provide instrument discovery, subscription management, trading-calendar, and job-status REST APIs for downstream integration. |

## Explicitly out of scope (see [`SCOPE_AND_BOUNDARIES.md`](SCOPE_AND_BOUNDARIES.md))

Pricing, implied volatility, Greeks, options/volatility/liquidity analytics,
feature engineering, dataset labeling, and forecasting are **not** S1
functional requirements — they belong to S2/S3.
