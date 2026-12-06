# Known Limitations

These are deliberate scope boundaries or unverified capabilities — distinct
from [`KNOWN_ISSUES.md`](KNOWN_ISSUES.md), which lists confirmed defects.

## Provider coverage

- Only Kite Connect is the active live broker (`LiveMarketDataProvider`
  single-seam policy). DhanHQ and Angel One live-feed code exists and is
  implemented, but is not the active live source — see
  [`../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md`](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md).
- Dhan historical options data has fixed-contract vs. ATM-relative rolling
  limitations documented in `docs/archive/DHAN_HISTORICAL_API_COVERAGE.md` and
  `docs/archive/EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` — re-verify against
  current code before relying on these for new work.

## Runtime verification gaps

- The bounded Flink derivation job (3m/10m/30m/1h/1d) has been proven against
  a **live** Flink cluster + real Iceberg JDBC catalog + real Garage S3, but
  only on the **empty-result** path (no archived ticks existed for the test
  instrument/date). A populated-data run producing real multi-timeframe
  OHLCV output on a live cluster has not been performed.
- The Spring application's own `FlinkRestClient`/`DerivationOrchestrationService`
  code path has never itself submitted a job to a live cluster — only the
  equivalent `flink run` CLI path has (same Flink REST API, different Java
  client code).
- The application's own `ParquetExportClient`/`S3Presigner` Java code path
  has not been exercised against live Garage; the presigned-URL *mechanism*
  was independently confirmed correct via a direct `boto3` test using the
  same AWS SigV4 signing approach.
- No live Kafka consumer-lag value has been sampled from the Micrometer
  `MicrometerConsumerListener` wiring — it is code-complete, not
  traffic-verified.
- Correction reconciliation (Kafka consumer → stale-partition scheduler →
  Flink reprocessing → Iceberg reconciliation) has not been proven as one
  continuous loop against live Kafka + live Flink.

## Performance

- No reproducible throughput/latency benchmark exists for this repository
  state. Any figures in `docs/archive/HISTORICAL_PERFORMANCE_AND_SCALE_MODEL.md`
  are explicitly labeled theoretical estimates in that document and must not
  be treated as measured capacity. See
  [`../10-performance/`](../10-performance/).
- A real Flink run surfaced a genuine resource-sizing constraint
  (`NoResourceAvailableException` at parallelism 4 against only 2 available
  task slots in the dev compose topology) — current compose defaults are not
  sized for production parallelism.

## Architecture

- Rust sidecar integration for tick decoding was never built; the decoder
  library exists and was verified standalone, but the production live
  pipeline is 100% JVM-based today.
- Iceberg table partitioning for the candle table is day-only on
  `bucket_start_time`, with no instrument dimension — every instrument-scoped
  query scans full daily partitions. This is a present-tense query-performance
  limitation, not just a future design choice (see `docs/archive/service-1-phase5/GAP_ANALYSIS_CORRECTED.md`, G7 — re-verify current partition spec before treating as still-current).
- No early-closure trading-session modeling exists anywhere in the platform
  (pre-existing, platform-wide limitation, not introduced by recent work).

## Security

- Service-to-service auth (`ServiceApiTokenFilter`) is a shared-secret bearer
  token with no per-caller identity or scopes — adequate for a same-trust-
  boundary S1→S2/S3 call pattern, but cannot express fine-grained access
  control (e.g., "S3 may read coverage metadata but not raw OHLCV").
