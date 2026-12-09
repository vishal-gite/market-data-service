# Service Purpose

## What this service is

**Service 1 (Market Broker Data Cluster, MBDC; formerly Market Data Service)** is the market-data acquisition, normalization,
validation, processing, persistence, reconciliation, and distribution layer of a
three-service Indian-equity/derivatives market-data and forecasting platform
(`vishalsgite/market-data-service`). It is a Java 21 / Spring Boot 3 application
with a companion `flink-datalake` module (Apache Flink + Apache Iceberg) for
large-scale historical data-lake processing.

## Why it exists

Downstream services need a single, trustworthy source of **normalized, corrected,
point-in-time-accurate** market data instead of each re-implementing broker
connectivity, instrument identity resolution, candle aggregation, and data-quality
handling independently. Centralizing this in one service means:

- Broker-specific quirks (binary WebSocket framing, rate limits, auth flows,
  instrument-master formats) are handled once.
- Canonical instrument identity (the same NSE/BSE contract, resolved consistently
  regardless of which broker supplied the tick) is resolved once, with point-in-time
  provider→canonical mappings so historical reprocessing remains correct even after
  mapping changes.
- Corrections (late ticks, broker-side revisions) are reconciled once, with a single
  authoritative-candle-selection algorithm, instead of every consumer guessing.

## The platform

| Service | Owns | Technology |
|---|---|---|
| **S1 — Market Broker Data Cluster (MBDC)** (this repo) | Ingestion, normalization, quality, ordering, candle aggregation, corrections, historical ingestion, Kafka publication, operational (TimescaleDB) + lake (Iceberg/Garage) persistence, dataset assembly/export/lineage | Java 21, Spring Boot, Flink, Iceberg |
| **S2 — Market Analytics Service** | Pricing, implied volatility, Greeks, options/futures/volatility/liquidity analytics | Java 21, Spring Boot |
| **S3 — Feature Engineering Service** | Feature catalogue, computation, datasets, labels, feature serving | Python 3.12 |

**Service boundary (non-negotiable):** S1 does **not** compute prices, implied
volatility, Greeks, features, or forecasts. If any such logic is ever found inside
this repository it is a documented scope deviation, not a feature — see
[`SCOPE_AND_BOUNDARIES.md`](SCOPE_AND_BOUNDARIES.md).

## Consumers

- **S2** consumes normalized live ticks/candles from Kafka for real-time analytics.
- **S3** consumes market + analytics events, and separately pulls bounded historical
  datasets (OHLCV/OI, multiple timeframes) via S1's historical query/export APIs for
  feature engineering and training-dataset construction.
- Both S2 and S3 rely on S1's correction and lineage guarantees to avoid silently
  training/pricing on since-corrected data.

## Inputs and outputs (at a glance)

**Inputs:** broker WebSocket ticks (Kite Connect, DhanHQ, Angel One), broker REST
historical APIs, broker instrument masters, trading-calendar/session reference data.

**Outputs:** normalized live ticks and 1m/5m/15m (and, for historical datasets,
3m/10m/30m/1h/1d) candles over Kafka; TimescaleDB-persisted operational data;
Iceberg/Parquet historical archive in Garage (S3-compatible) object storage;
versioned research datasets with lineage, queryable via REST and exportable as
Parquet.

See [`FUNCTIONAL_REQUIREMENTS.md`](FUNCTIONAL_REQUIREMENTS.md) for the full
requirement set and [`IMPLEMENTATION_STATUS.md`](IMPLEMENTATION_STATUS.md) for what
is actually implemented and verified today.
