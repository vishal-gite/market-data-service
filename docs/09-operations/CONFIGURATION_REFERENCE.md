# Configuration Reference

## Deployment, subscription and flow controls

Use the [base application YAML](../../src/main/resources/application.yml), [NIFTY override](../../src/main/resources/application-nifty-first.yml) and [configuration binding](../../src/main/java/com/marketdata/config/application/ApplicationProperties.java) for current keys. The [Compose overlay](../../docker-compose.nifty-first.yml) mounts the operator-supplied manifest. These are settings, not capacity guarantees.

| Key | Base behavior and NIFTY-first override |
| --- | --- |
| `marketdata.live.role` / `MBDC_LIVE_ROLE` | Defaults to `GATEWAY`. Exactly one claims the database singleton. `HISTORICAL` has no live broker ownership; separately configured live feeds must be off. |
| `marketdata.subscription.selection.mode` | `LEGACY` by default. `SHADOW` audits adaptive candidates without giving them subscription authority. `ADAPTIVE` dispatches the selected set and is required by the restricted profile. |
| `marketdata.subscription.selection.universe.*` | Base underlyings NIFTY/BANKNIFTY, both spot aliases and India VIX benchmarks. `nifty-first` changes the list to NIFTY and NIFTY 50/India VIX benchmarks, with futures on. It sets `restrict-live=true` and reads `manifest` from `MBDC_LIVE_SCOPE_MANIFEST`. The Compose mount takes `MBDC_LIVE_SCOPE_MANIFEST_PATH`. |
| `marketdata.subscription.selection.expiry.*` | Base enables nearest, next and monthly candidates, bounded by three option and two futures expiries. The restricted profile uses nearest and next, two each, with monthly selection off. The manifest pins exact UTC expiry; the selection policy uses Asia/Kolkata session dates. |
| `marketdata.subscription.selection.strike.*` | Base adaptive policy `HYBRID` with ten baseline wings. Other enum values are `FIXED_WINGS`, `SPOT_RELATIVE` and `EXPECTED_MOVE`. NIFTY-first uses fixed five wings per side and straight multipliers of 1 for all regimes. Standalone `marketdata.subscription.options.atm-wing-count=10` controls the legacy strategy. |
| `marketdata.subscription.selection.coverage.*` | Base adaptive cap 48 options per underlying and 150 total. Restricted cap 44 options and 48 total. Availability, exact expiry, liquidity tier and pinned evidence determine actual membership. |
| `marketdata.subscription.selection.anti-churn.*` | Two-minute cooldown, five-minute minimum dwell and two repeated evaluations by default. Default promotion/demotion scores are 0.75/0.45. In restricted mode out-of-scope targets never use dwell or cooldown as an exception. |
| `marketdata.subscription.selection.modes.*` | Default core benchmarks `QUOTE`, core options `FULL`, extended `QUOTE`, monitoring `LTP`, futures `FULL`. The restricted profile inherits these values. It excludes out-of-wing monitoring candidates. Mode/field compatibility remains a live-test prerequisite. |
| `marketdata.subscription.reconciliation-interval-ms` | Periodic lifecycle check defaults to 30,000 ms. Lifecycle scheduling also includes Asia/Kolkata warmup, intraday and close checks. The singleton gate controls writes. |
| `marketdata.provider.kite.*` | Configured cap one WebSocket and 3,000 tokens per connection. Historical request setting 3/s, separate from the WebSocket. The session validity buffer is 30 minutes. Use manual Kite auth in a controlled run. See provider-specific notes for Dhan and Angel One. |
| `marketdata.provider.dhan.*` and `marketdata.provider.angel-one.*` | Live feeds default off. Dhan accepts `TICKER`, `QUOTE` or `FULL`. Angel One accepts `LTP`, `QUOTE` or `SNAP_QUOTE`. Leave both feeds off for the controlled Kite deployment. Their configured socket and token limits apply to separate provider integrations. |
| `marketdata.ingestion.*` | Bounded frame inbox 65,536, one decode worker, four ordering lanes via `worker-threads`, lane capacity 4,096 and 50 ms submit timeout. Idle timeout 5 s and heartbeat audit interval 2,000 ms. Saturation rejection is measured explicitly. |
| `marketdata.health.*`, `marketdata.buffer.*` | Stale tick threshold 15 s. Reconnect backoff 500 ms–10 s and zero configured attempt cap means retry without a count limit under the existing reconnect policy. Base persistence-buffer settings are 1,000 rows and 1,000 ms flush interval. |
| Spring datasource, Redis and Kafka | Base hosts, security and connection settings are in YAML and the Compose files. Keep data on persistent volumes. Monitor inbox/lane saturation, producer acknowledgements, SQL/Redis failures, spool backlog, reconnect age, memory and storage independently. |

The tradable Kite `LTP` frame is price-only. `QUOTE` includes quantity, cumulative volume and OHLC, with no wire trade/exchange timestamp, OI or depth in the implemented format. The FULL decoder handles variants with timestamps and depth, and reads OI only for the OI-bearing variant. Index packet types have their own fields. Treat normalized receipt fallback and missing values as such. [Kite field mapping](../03-data-providers/KITE_CONNECT_INTEGRATION.md) · [Downstream contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md)

Primary configuration source: `src/main/resources/application.yml` (Spring
Boot), overridden at runtime by the environment variables set in
`docker-compose.yml`. This document summarizes the categories; always check
`application.yml` directly for the authoritative current defaults/property
names, since configuration evolves faster than documentation.

## Single-underlying deployment

`SINGLE_UNDERLYING` is the initial deployment policy. Run one primary spot and its configured futures and options, with India VIX as market context. The packaged `nifty-first` overlay selects NIFTY for development and qualification. The default multi-underlying selector, independently configured historical ingestion and gateway ownership rules remain available.

The adaptive selector uses the effective `marketdata.subscription.selection.universe.underlyings`, `spot-symbols`, `benchmark-symbols` and `include-futures`. Set `restrict-live=true` and mount the compatible QFAE manifest. For future BANKNIFTY qualification, supply the BANKNIFTY primary and spot mapping, the BANKNIFTY spot plus India VIX benchmarks, and the required derivative policy via external Spring configuration. Use a compatible manifest, exact-expiry routing/schedules and a controlled deployment of the same artifacts. There is no packaged BANKNIFTY-only deployment or tested configuration-only switchover in the current evidence.

`SelectionProperties.Universe` rejects an empty or duplicate restricted underlying list and disallows a disabled configured spot as a benchmark. `RestrictedLiveUniverse` matches configured spot symbols, benchmarks and futures policy to the manifest, then verifies provider identities and timing when granting permits. These checks do not enforce exactly one primary or require India VIX specifically. Before deployment, verify that effective configuration and the manifest contain exactly one primary and the authoritative India VIX context. Leave Dhan, Angel One and the experimental Rust sidecar disabled for the controlled Kite gateway. A separate gateway cannot claim the same database singleton. [Shared preflight and open automation gaps](https://github.com/vishal-gite/market-analytics-service/blob/main/docs/09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment-preflight)

Primary selection is driven by the configured spot map. `MarketContextProvider` still recognizes India VIX by the NSE index symbol, and `MarketContext` retains compatibility accessors for NIFTY and BANKNIFTY. Switching between those primaries does not require changing the VIX symbol. Generalizing the volatility benchmark is outside the approved scope.

## Datasource / persistence
`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`,
`SPRING_DATASOURCE_PASSWORD` — TimescaleDB connection.
`MARKETDATA_PERSISTENCE_FALLBACK_SPOOL_DIR`,
`MARKETDATA_PERSISTENCE_EMERGENCY_SPOOL_DIR` — local disk spool directories
used when the database is unavailable (see
[`RUNBOOKS.md`](RUNBOOKS.md)).

## Redis
`SPRING_DATA_REDIS_HOST`, `SPRING_DATA_REDIS_PORT`,
`SPRING_DATA_REDIS_PASSWORD`.

## Kafka
`SPRING_KAFKA_BOOTSTRAP_SERVERS`.
`MARKETDATA_PUBLISHING_FALLBACK_SPOOL_DIR` — local spool for publication
fallback when Kafka is unavailable.
`MARKETDATA_ARCHIVE_STAGING_DIR` — staging directory for historical archive
events before Flink consumption.

## Broker credentials
`KITE_API_KEY`, `KITE_API_SECRET`, `KITE_REDIRECT_URL`,
`TOKEN_ENCRYPTION_SECRET` (encrypts stored broker access tokens at rest).
Dhan/Angel One credentials: see
[`../03-data-providers/`](../03-data-providers/) for the specific property
names per provider.

## Security
`MARKETDATA_SECURITY_SERVICE_API_TOKEN` (env: `SERVICE1_API_TOKEN`) — shared
bearer token validated by `ServiceApiTokenFilter` for the protected REST
surface. **If unset, every protected request is rejected (KI-01)** — this is
currently a fail-closed-at-request-time rather than fail-fast-at-startup
behavior; be aware when debugging unexpected 401/403s after a fresh
deployment.

## Data lake (Flink/Iceberg/Garage)
`ICEBERG_JDBC_URI`, `ICEBERG_JDBC_USER`, `ICEBERG_JDBC_PASSWORD`,
`ICEBERG_WAREHOUSE`, `DATALAKE_S3_ENDPOINT`, `DATALAKE_S3_ACCESS_KEY_ID`,
`DATALAKE_S3_SECRET_ACCESS_KEY`, `DATALAKE_S3_BUCKET`, `AWS_REGION` (set to
`garage-local`, must match `infra/garage/garage.toml`'s configured
`s3_region` even though it isn't used for endpoint routing),
`AWS_REQUEST_CHECKSUM_CALCULATION`, `AWS_RESPONSE_CHECKSUM_VALIDATION` (both
must be `when_required` for Garage v1.0.1 compatibility — see
[`DEPLOYMENT_TOPOLOGY.md`](DEPLOYMENT_TOPOLOGY.md)).

## Observability / logging
`LOG_SERVICE` (fixed to `S1`), `LOG_FILE_DIRECTORY`, `LOG_LEVEL`,
`APP_ENVIRONMENT`. Micrometer metrics are exposed via Spring Boot Actuator —
see [`MONITORING.md`](MONITORING.md).

## Precedence
Environment variables set by `docker-compose.yml` override
`application.yml` defaults (standard Spring Boot relaxed-binding behavior).
Never hardcode a secret value in `application.yml` or any committed file —
secrets must only ever be supplied via `.env` (untracked) or a secret
manager in production.
