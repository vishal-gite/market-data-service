# Market Broker Data Cluster (MBDC)

MBDC is the platform's configuration-driven market-data and broker connectivity service. It normalizes and qualifies observations, resolves canonical identities, publishes Kafka events, maintains live quotes and candles, and provides independent historical ingestion and research access. QFAE owns quantitative analytics. Feature engineering, prediction and order placement are outside this service.

The first controlled gateway follows the [single-underlying deployment policy](docs/09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment) with NIFTY 50 spot, configured NIFTY futures and CE/PE options, and India VIX. The default remains the unrestricted legacy selector with multiple underlyings. BANKNIFTY code and historical paths remain available and live activation is deferred until NIFTY qualification.

Start with the [documentation index](docs/README.md). For deployment use the [restricted gateway runbook](docs/09-operations/RUNBOOKS.md#nifty-first-restricted-gateway), [configuration](docs/09-operations/CONFIGURATION_REFERENCE.md) and [current status](docs/01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary). AI agents read [AGENTS.md](AGENTS.md).

Use Java 21. Run `mvn test` for the main module and `mvn -pl flink-datalake test` for historical data-lake changes. Local Compose reuses Kafka, TimescaleDB, Redis and optional historical services. Start from the [.env template](.env.example), use purpose-specific fixture credentials or the authorized secret store, and follow [deployment topology](docs/09-operations/DEPLOYMENT_TOPOLOGY.md). A gateway connecting to Kite requires the controlled [manual authentication procedure](docs/09-operations/RUNBOOKS.md#nifty-first-restricted-gateway).
