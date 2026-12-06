# Scope and Boundaries

## Service 1 owns

- Broker (Kite Connect, DhanHQ, Angel One) WebSocket/REST connectivity and auth.
- Binary tick packet decoding and normalization into canonical models.
- Canonical instrument identity resolution (point-in-time provider→canonical
  mappings), including explicit handling of unresolved/ambiguous mappings.
- Data quality validation, duplicate detection, out-of-order/late-tick handling.
- In-memory tick processing and OHLC candle aggregation (1m base + derived
  timeframes), including corrections to already-published candles.
- Historical market-data ingestion (backfill), checkpointing, and recovery.
- Kafka event publication (live ticks/candles, corrections, historical archive
  events, dataset lifecycle events).
- TimescaleDB persistence (operational store) and Redis (latest-quote cache).
- Data-lake processing: Flink streaming archival to Iceberg/Parquet in Garage,
  bounded Flink derivation jobs for additional timeframes, correction
  reconciliation against the lake, Iceberg table maintenance.
- Research dataset assembly, versioning, lineage, historical query API, and
  asynchronous Parquet export.
- Operational metrics and monitoring for all of the above.

## Service 1 explicitly does NOT own

- **Pricing, implied volatility, Greeks, options/futures/volatility/liquidity
  analytics** — these are Service 2's responsibility. S1 publishes normalized
  market data; it does not price anything.
- **Feature engineering, dataset labeling for ML training, feature serving** —
  these are Service 3's responsibility. S1's "research dataset" APIs provide
  *bounded historical OHLCV/OI data*, not engineered features or training
  labels — do not confuse the two. A "dataset" in S1's vocabulary is a
  versioned slice of market data; a "dataset" in S3's vocabulary is a
  feature/label training set built *from* S1's data.
- **Forecasting or any ML model logic of any kind.**

If any component inside this repository appears to perform pricing, Greeks,
feature computation, or forecasting, it is either (a) a mislabeled/legacy
artifact that predates the current boundary and should be flagged in
[`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md),
or (b) an explicitly documented, approved scope deviation recorded in
[`../12-decisions/`](../12-decisions/). Absent such a record, assume (a).

## Candle timeframes vs. forecasting horizons

S1's timeframes (1m, 3m, 5m, 10m, 15m, 30m, 1h, 1d) describe **candle
aggregation windows** — how raw ticks are bucketed into OHLCV/OI bars. They are
**not** forecasting horizons. A "5-minute-ahead price forecast" is an S2/S3
concern that may *consume* 5m candles as input, but the candle timeframe itself
carries no predictive semantics and S1 makes no forecasting claims about any
timeframe.

## Provider activation policy

Not all three providers are active simultaneously. The live broker is
intentionally a single fixed seam (`LiveMarketDataProvider`), not a
runtime-configurable multi-broker switch — see
[`../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md`](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md)
for current activation status per provider. This documentation restructuring
does not change that policy.

## Boundary with historical/phase-specific documentation

Historical phase reports (`docs/archive/`) describe how the system evolved but
are not required to understand the *current* architecture — see
[`IMPLEMENTATION_STATUS.md`](IMPLEMENTATION_STATUS.md) and
[`../02-architecture/`](../02-architecture/) for the current state.
