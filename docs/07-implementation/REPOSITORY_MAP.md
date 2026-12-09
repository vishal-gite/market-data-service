# Repository Map — Market Broker Data Cluster (MBDC)

This document describes the top-level physical layout of the `market-data-service` repository: what lives where, which parts are independently built, and how to build each one.

## 1. Top-level layout

```
market-data-service/
├── pom.xml                        # Root Maven build — the Spring Boot application module
├── src/main/java/com/marketdata/  # Main application source (17 top-level packages, ~648 files)
├── src/main/resources/            # application.yml, db/migration (Flyway), static config
├── src/test/java/...              # Unit + integration tests (JUnit 5, Testcontainers, embedded-postgres)
├── flink-datalake/                # Independent Maven module: Flink/Iceberg batch & streaming jobs
│   ├── pom.xml                    # Separate reactor, NOT included as a <module> of the root pom
│   └── src/main/java/com/marketdata/datalake/
├── rust/                          # Rust sidecar (separate toolchain; communicates only via Kafka)
├── docs/                          # Project documentation (architecture, audits, runbooks, this folder)
│   └── 07-implementation/         # ← this documentation set
└── docker-compose*.yml / infra    # Local dev infra (Kafka, Postgres/Timescale, Redis, etc.), if present
```

The repository hosts **three independently built artifacts** that communicate exclusively over Kafka (and, for historical data, Postgres/Iceberg) — they deliberately do **not** share a classpath:

1. **Main Spring Boot application** (root `pom.xml`) — real-time ingestion, normalization, quality, candle aggregation, auth, subscriptions, instrument master, historical REST APIs, and orchestration of the Flink jobs.
2. **`flink-datalake`** — standalone Flink/Iceberg jobs for archival, derivation, compaction, and query/export of historical candle data.
3. **`rust/`** — a Rust sidecar (see `rustsidecar` package in the main module for the Java-side integration point); out of scope for this Java-focused documentation set beyond its Java-side touchpoints.

## 2. Build tooling

| Module | Build tool | Java target | Key framework/version |
|---|---|---|---|
| Root (`pom.xml`) | Maven | Java 21 (`<source>21</source>`/`<target>21</target>`, `-parameters` compiler arg) | Spring Boot 3.3.2 |
| `flink-datalake/pom.xml` | Maven (separate module, not in root reactor) | Compiled with `--release 17` from a JDK 21 toolchain (cluster runs `flink:1.20.5-scala_2.12-java17`) | Flink 1.20.5, Iceberg 1.12.0 |

### Root module key dependencies (from `pom.xml`)
- `spring-boot-starter-web`, `spring-boot-starter-data-jdbc`, `spring-boot-starter-data-redis`, `spring-boot-starter-validation`, `spring-boot-starter-actuator`, `spring-boot-starter-security`
- `spring-kafka`
- `postgresql` (runtime) + `flyway-core` / `flyway-database-postgresql` (10.10.0) for schema migrations
- `com.zerodhatech.kiteconnect` (3.1.14) — Kite Connect (Zerodha) broker integration
- `bucket4j-core` (8.10.1) — rate limiting for historical provider APIs
- `micrometer-registry-prometheus` — metrics export
- `jackson-datatype-jsr310`, `commons-pool2` (Redis connection pooling)
- Test: `spring-boot-starter-test`, `spring-kafka-test`, `testcontainers` (postgresql, kafka), `io.zonky.test` embedded-postgres (Docker-independent Postgres integration tests)

### `flink-datalake` key dependencies
- Flink 1.20.5 (`flink-streaming-java`, `flink-clients`, `flink-connector-kafka`), Iceberg 1.12.0 (`iceberg-core`, `iceberg-flink-runtime-1.20`, AWS bundle for S3 catalogs/storage)
- `maven-shade-plugin` shades only what is **not** already present in the target Flink cluster's `/opt/flink/lib` (flink-connector-kafka, Iceberg runtime + AWS bundle, JDBC drivers, Jackson) to avoid duplicate/incompatible classes on the cluster classpath.

## 3. Why `flink-datalake` is a separate module

The module's own `pom.xml` javadoc explains the rationale: Flink/Iceberg bring older, shaded versions of Guava/Jackson/Netty that conflict with the Spring Boot application's own dependency versions. Keeping it out of the root reactor means:
- The Spring Boot app can be built/run with no awareness of Flink's dependency tree.
- The Flink module is packaged as its own shaded/fat JAR for submission to a Flink cluster (`flink run ...`).
- The two modules only ever exchange data via Kafka topics and shared Postgres/Iceberg state — never Java objects — so duplicated DTOs (e.g. `DerivationTaskSpecDto` in the main module vs. `DerivationTaskSpec` in `flink-datalake`) are an intentional, documented pattern, not an oversight.

## 4. How to build each module

```powershell
# Main Spring Boot application (root module)
mvn clean package

# flink-datalake (built independently, produces its own shaded jar)
mvn -f flink-datalake\pom.xml clean package
```

Run the main application locally:
```powershell
mvn spring-boot:run
# or
java -jar target\market-data-service-*.jar
```

Submit a Flink job (example — archive job) to a cluster:
```powershell
flink run -c com.marketdata.datalake.job.DataLakeArchiveJob flink-datalake\target\flink-datalake-*.jar
```

## 5. Related documents in this folder
- [`MODULE_REFERENCE.md`](./MODULE_REFERENCE.md) — role of each Maven module in more detail
- [`PACKAGE_REFERENCE.md`](./PACKAGE_REFERENCE.md) — purpose of each top-level Java package
- [`CLASS_CATALOG.md`](./CLASS_CATALOG.md) — architecturally significant classes by subsystem
- [`EXECUTION_ENTRY_POINTS.md`](./EXECUTION_ENTRY_POINTS.md) — REST/Kafka/Scheduled/Flink entry points
- [`COMPONENT_DEPENDENCY_MAP.md`](./COMPONENT_DEPENDENCY_MAP.md) — Mermaid dependency diagrams
