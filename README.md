# Market Broker Data Cluster (MBDC) — Service 1

Service 1 of the Zerored Market Data Platform (formerly named "Market Data
Service"; renamed to Market Broker Data Cluster upon Part 5/final
development-closure acceptance — see `CHANGELOG.md`). Ingests live and
historical market data from Indian-equity/derivatives brokers (Kite, Dhan,
Angel One), normalizes and validates it, aggregates OHLCV candles with
correction support, persists to TimescaleDB, publishes to Kafka, and
maintains a historical Iceberg/Parquet data lake (via the `flink-datalake`
module) with dataset versioning, bounded query, and export capabilities.

This service **does not** implement pricing, implied volatility, Greeks,
forecasting, or feature engineering — those are owned by Service 2 (Market
Analytics) and Service 3 (Feature Engineering), separate repositories. See
[`docs/01-overview/SCOPE_AND_BOUNDARIES.md`](docs/01-overview/SCOPE_AND_BOUNDARIES.md).

## Documentation

Full documentation lives under [`docs/`](docs/). Start here:

- **New to this repo?** [`docs/01-overview/SERVICE_PURPOSE.md`](docs/01-overview/SERVICE_PURPOSE.md),
  then [`docs/02-architecture/SYSTEM_CONTEXT.md`](docs/02-architecture/SYSTEM_CONTEXT.md).
- **What's actually implemented and verified?** [`docs/01-overview/IMPLEMENTATION_STATUS.md`](docs/01-overview/IMPLEMENTATION_STATUS.md).
- **Working on a specific area?** [`docs/13-ai-enablement/CODEBASE_NAVIGATION.md`](docs/13-ai-enablement/CODEBASE_NAVIGATION.md).
- **AI agents**: read [`AGENTS.md`](AGENTS.md) first.
- **Known issues / technical debt / glossary**: [`docs/11-knowledge-base/`](docs/11-knowledge-base/).
- **Architectural decisions**: [`docs/12-decisions/README.md`](docs/12-decisions/README.md).

Documentation structure:

| Folder | Contents |
|---|---|
| `docs/01-overview` | Purpose, scope, requirements, implementation status |
| `docs/02-architecture` | System context, layers, key flows, Flink/Iceberg LLD |
| `docs/03-data-providers` | Kite/Dhan/Angel One integration reference |
| `docs/04-data-processing` | Normalization, quality/dedup, candles, corrections, dataset lineage |
| `docs/05-data-platform` | Database architecture, data dictionary, migrations, Redis |
| `docs/06-api-contracts` | REST API reference, Kafka topics, S2/S3 integration |
| `docs/07-implementation` | Repository map, module/package/class reference, entry points |
| `docs/08-testing` | Testing strategy, test inventory |
| `docs/09-operations` | Deployment topology, configuration, runbooks, monitoring |
| `docs/10-performance` | Measured vs. expected performance, scalability |
| `docs/11-knowledge-base` | Known issues, limitations, technical debt, glossary, FAQ |
| `docs/12-decisions` | Architecture Decision Records (ADRs) |
| `docs/13-ai-enablement` | AI-agent task playbooks, invariants, change-impact guide |
| `docs/archive` | Superseded phase-specific historical reports (context only) |

## Run locally with Docker Desktop

Start Docker Desktop, copy `.env.example` to `.env`, replace every sample value (including the Kite credentials) with actual credentials/secrets, then run in PowerShell from this project folder:

```powershell
Copy-Item .env.example .env
# Edit .env before starting the services.
docker compose -f docker-compose.yml up --build --watch
```

This builds the `market-data-service:local` image and starts the service with TimescaleDB/PostgreSQL, Redis, and Kafka. Flyway applies the versioned schema migrations at application startup. Compose watches `src` and `pom.xml`; changes rebuild the image and replace the app container.

The service is available at <http://localhost:8080>. PostgreSQL, Redis, and Kafka host ports bind to loopback by default. To stop the stack, press `Ctrl+C`; to remove its containers later, run `docker compose -f docker-compose.yml down`. Database and broker data are stored in Docker volumes and are preserved by `down`. Use `docker compose -f docker-compose.yml down --volumes` only if you intend to delete that data.

For a one-time build and background start without file watching:

```powershell
docker compose -f docker-compose.yml up --build --detach
docker compose -f docker-compose.yml logs --follow app
```

The TimescaleDB container initializes the `timescaledb` extension and a non-superuser `market_user` role before the app starts. The SQL migrations require that extension to be present; for a managed or external database, provision TimescaleDB and grant the application role schema creation privileges before enabling Flyway.

This Compose file is a single-host deployment profile, not a highly available production topology: Kafka is a single KRaft broker with plaintext listeners, Redis is standalone, and TimescaleDB is a single container. Do not expose these ports publicly or treat this stack as a substitute for secured, replicated production services. Use unique secrets and externalize them through your deployment secret manager. The `.env.example` values are intentionally non-functional reminders, not safe credentials.

## Subscription selection rollout

Adaptive selection is controlled by `marketdata.subscription.selection.mode` and defaults to `LEGACY`, preserving the existing strategy as the live subscription authority.

- `LEGACY` uses the existing benchmark and available-contract ATM-wing strategies.
- `SHADOW` computes adaptive candidates and writes decision/comparison audit rows, but keeps legacy targets authoritative and never dispatches adaptive-only changes.
- `ADAPTIVE` makes the adaptive selection authoritative. Enable it only after reviewing shadow decisions and confirming the subscription, audit, and database behavior in the target environment.

To run shadow mode, set `MARKETDATA_SUBSCRIPTION_SELECTION_MODE=SHADOW` (or the matching YAML property), deploy, then inspect the `selection_decision_runs` and `selection_decisions` tables and the structured reconciliation logs. Compare selected/rejected reasons, coverage groups, tiers, modes, and legacy comparison identities across multiple expiry and volatility conditions. Revert the property to `LEGACY` for immediate strategy fallback.

The adaptive selector resolves actual contracts from the active instrument master, applies coverage before liquidity ranking, and uses configurable strike, expiry, tier, budget, mode, and anti-churn defaults. These defaults are initial engineering settings, not empirically calibrated market parameters. Liquidity screening uses observations available to this process; broader periodic REST quote screening is not enabled. Out-of-range monitoring contracts use LTP, so they cannot be promoted on OI/depth evidence until those metrics are available. INDIA VIX is the current expected-move/regime proxy; historical realized volatility is not yet a selection input. Forecast eligibility remains downstream and is not inferred from subscription membership.

Database migrations V8 and V9 add subscription-selection metadata/audit tables and aggregate order-quantity tick columns. Database migration execution, TimescaleDB integration, live Kite behavior, and multi-socket production behavior must be verified in the deployment environment; unit tests do not establish those integrations.

## Testing

```powershell
mvn test                          # main module
mvn -pl flink-datalake test       # flink-datalake module
```

See [`docs/08-testing/TESTING_STRATEGY.md`](docs/08-testing/TESTING_STRATEGY.md)
for test categories and infrastructure requirements (Docker is required for
Testcontainers-backed Postgres tests).

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md).

## Security

See [`SECURITY.md`](SECURITY.md) for how to report a vulnerability.

## Changelog

See [`CHANGELOG.md`](CHANGELOG.md).

## License

No license file is present in this repository as of this writing; treat the
codebase as proprietary/all-rights-reserved unless and until a license file
is added.
