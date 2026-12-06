# Testing Strategy

## Test categories

| Category | Pattern | Count (files) | What it proves |
|---|---|---|---|
| Plain unit tests | `*Test.java` (no Postgres/Integration suffix) | 144 | Isolated class/method behavior with fakes/mocks, no external infrastructure |
| Postgres-backed integration tests | `*PostgresTest.java` | 10 | Real PostgreSQL semantics (constraints, `ON CONFLICT`, aggregates, Flyway migrations) that an H2/in-memory fake cannot faithfully reproduce |
| Integration tests (Flink/Kafka) | `*IntegrationTest.java` | 2 | End-to-end behavior across a Flink MiniCluster / Iceberg / embedded infrastructure |
| Spring context test | `MarketDataServiceApplicationTests` | 1 | Application context loads successfully |

**Repository totals** (main module `src/test` + `flink-datalake/src/test`, measured
directly from source at documentation time): **156 test files, 772 `@Test`
methods**. Treat this as a point-in-time measurement, not a guarantee — re-run
the count command below to refresh:

```powershell
Get-ChildItem -Recurse -Filter '*Test.java' -Path src\test,flink-datalake\src\test |
  Where-Object { $_.FullName -notlike '*\target\*' } | Measure-Object
```

## Postgres-backed test pattern

Two sub-patterns are used, both verified in source:

1. **Testcontainers `PostgreSQLContainer`** (e.g.
   `JdbcCanonicalInstrumentRepositoryPostgresTest`,
   `JdbcInstrumentMasterSnapshotRepositoryPostgresTest`,
   `CandleCorrectionEnginePostgresTest`) — starts a real disposable Postgres
   16 container, requires Docker, aborts the test (not fails) via
   `TestAbortedException` if Docker is unavailable.
2. **`io.zonky.test:embedded-postgres` + real Flyway migration** (e.g.
   `CandleCorrectionOutboxPostgresTest`, `DatasetProcessingFoundationPostgresTest`)
   — runs an embedded Postgres engine and genuinely executes the real
   `V19__*.sql`..`V27__*.sql` migration files from
   `src/main/resources/db/migration`, baselined at a specific prior version
   with hand-built FK-target stub tables for the pre-baseline schema it
   doesn't actually run. **The baseline version is a load-bearing detail**:
   when a new migration adds an FK to a table created after the current
   baseline, the baseline must be moved forward (this already happened once,
   V24→V18 baseline became insufficient once V27 added an FK to a V20 table —
   see `CandleCorrectionOutboxPostgresTest`'s class javadoc).

**Why this matters**: `V13__candle_canonical_identity.sql`'s original
`MIN(uuid)` defect (KI-07, now fixed) was invisible to any H2-based test and
was only caught by running the real migration chain against real
PostgreSQL/TimescaleDB. Any migration using non-trivial aggregates, casts, or
Postgres-specific syntax must be exercised this way, not only against H2.

## Known test-quality gap

`JdbcExportJobRepositoryPostgresTest` exists but contains **zero `@Test`
methods** (KI-08) — "Tests run: 0, Failures: 0" for this class must not be
read as verification. Any new Postgres-backed test class must contain actual
assertions before being considered to provide coverage.

## Flink / Iceberg testing

`flink-datalake` tests (e.g. `DatasetDerivationJobTest`,
`DataLakeArchiveJobIntegrationTest`, `IcebergCatalogBootstrapTest`) use
Flink's `MiniClusterWithClientResource`/local execution environment and a
local/Hadoop Iceberg catalog pointed at a temp directory, not a running
Garage/MinIO instance, for most cases. Runtime-verified-against-real-Garage
claims are tracked separately in
[`../01-overview/IMPLEMENTATION_STATUS.md`](../01-overview/IMPLEMENTATION_STATUS.md)
— do not infer real-Garage verification from the presence of these tests
alone.

## Running tests

```powershell
mvn test                              # main module unit + Postgres-backed tests (Docker required for Testcontainers tests)
mvn -pl flink-datalake test            # flink-datalake module only
mvn test -pl flink-datalake -am        # flink-datalake plus its dependency (main module build)
```

Tests requiring Docker abort gracefully (not fail) when no Docker daemon is
available, via `TestAbortedException` checks against
`DockerClientFactory.instance().isDockerAvailable()`.

## What "full regression" means in this repository

Per `docs/archive/service-1-phase5/EXECUTION_TRACKER.md`, the most recent
full regression run reported **667/667 tests passing** with real Docker
infrastructure (Postgres, Kafka, Redis) up. That figure reflects the test
count *at that time*; always re-run and re-count rather than citing a stale
number as current.
