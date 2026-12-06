# Contributing

## Before you start
Read [`AGENTS.md`](AGENTS.md) and
[`docs/13-ai-enablement/CRITICAL_INVARIANTS.md`](docs/13-ai-enablement/CRITICAL_INVARIANTS.md).
This is a production financial-data ingestion service — correctness
invariants take priority over convenience or speed of delivery.

## Service boundaries
Do not add pricing, implied volatility, Greeks, forecasting, or feature
engineering logic to this repository. That is Service 2 (Market Analytics)
and Service 3 (Feature Engineering)'s domain. See
[`docs/12-decisions/ADR-008-service-boundaries.md`](docs/12-decisions/ADR-008-service-boundaries.md).
If you believe a boundary change is genuinely necessary, open an issue with
a justification, migration plan, and impact analysis before submitting code.

## Development workflow
1. Inspect existing source/config/tests for the area you're changing before
   writing new code — see
   [`docs/13-ai-enablement/CODEBASE_NAVIGATION.md`](docs/13-ai-enablement/CODEBASE_NAVIGATION.md).
2. Make the smallest correct change that satisfies the requirement.
3. Add or update tests covering the behavior you changed — see
   [`docs/08-testing/TESTING_STRATEGY.md`](docs/08-testing/TESTING_STRATEGY.md).
4. Run the relevant test module(s):
   ```powershell
   mvn test
   mvn -pl flink-datalake test
   ```
5. Update directly affected documentation (API contracts, migration history,
   known issues, implementation status) per
   [`docs/13-ai-enablement/DOCUMENTATION_MAINTENANCE.md`](docs/13-ai-enablement/DOCUMENTATION_MAINTENANCE.md).

## Database migrations
Migrations are **additive-only**. Never edit an already-applied migration
file. Add a new `V<next>__description.sql` file. Any migration using
non-trivial Postgres-specific syntax (aggregates, casts, JSON operators)
must be exercised against real PostgreSQL/TimescaleDB (Testcontainers or
embedded-postgres), not only H2 — see
[`docs/08-testing/TESTING_STRATEGY.md`](docs/08-testing/TESTING_STRATEGY.md)
for why.

## Kafka/REST contract changes
Treat published Kafka event schemas and REST response shapes as versioned
contracts consumed by Service 2/Service 3. See
[`docs/13-ai-enablement/CHANGE_IMPACT_GUIDE.md`](docs/13-ai-enablement/CHANGE_IMPACT_GUIDE.md)
before changing one.

## Code review expectations
- No fabricated or silently-defaulted market data (see Critical Invariants).
- No new credentials/secrets committed to source control.
- Claims of "tested"/"verified" must be backed by an actually-executed test
  or benchmark — distinguish code-level from runtime verification.
