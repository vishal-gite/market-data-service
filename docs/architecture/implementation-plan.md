# Market Data Service: Architecture Gap Audit and Delivery Plan

## Current-state audit

This repository is an existing Spring Boot modular monolith, not a blank scaffold. It has 16 of the requested top-level domain packages and approximately 375 Java source files. Several requested primitives already exist, including `ApplicationProperties`, virtual-thread configuration, token encryption, streaming instrument parsing, historical rate limiting, quote models, candle processing, recovery, publishing, and archive-related classes. Their presence does not establish protocol correctness, production readiness, or end-to-end integration.

| Area | Observed state | Gap / risk |
|---|---|---|
| Application layout | Existing bootstrap is `MarketDataServiceApplication`; the requested name is `MarketDataApplication`. The 16 domain roots are present except `api`. | Align naming and API boundary only with an explicit compatibility plan; avoid a broad package move. |
| Build and runtime configuration | Java 21 and Spring Boot 3.3.2 are configured. `ApplicationProperties` covers provider, ingestion, buffer, and health settings. | `application.yml` is the only profile file and uses local addresses and development fallback credentials. |
| Ingestion | Kite packet decoder, packet models, frame parsing, and instrument CSV parser exist. | Decoder has no focused tests; validate all field offsets, packet-size variants, non-zero slice offsets, and malformed-frame behavior against the authoritative Kite wire format before claiming correctness. The current decoder creates a result list and per-packet/depth objects, so the hot path is not allocation-free. |
| Persistence and schema | JDBC, PostgreSQL, batch, repository, and hypertable/archive-related classes exist. Six Flyway migrations now extend the existing `V1__initial_schema.sql` baseline with precision upgrades, compression, and the remaining module tables. | Migrations have not yet been executed against a clean TimescaleDB instance by automated integration tests. The baseline V1 is preserved because deployed Flyway checksums must remain stable. |
| Streaming and recovery | Kafka, Redis, reconnect, checkpoint, and replay packages exist. Checkpoint flush failures now retain dirty entries for retry, covered by a focused failure-injection test. | End-to-end delivery guarantees, spool durability, and restart recovery are not demonstrated by the available tests. |
| Tests and architecture enforcement | Focused unit tests exist for multiple modules, including checkpoint-write retry coverage. | End-to-end delivery, clean-database migration, architecture, and performance behavior remain unverified. The context test depends on external services; its documented database-credential failure has not been rechecked here. |
| Operations and deployment | A Java 21 multi-stage Dockerfile and `docker-compose.yml` provide a single-host TimescaleDB, Redis, Kafka, and app stack with health-based startup ordering and Compose rebuild/watch. | The Compose stack is not HA or security-hardened multi-node production infrastructure; Kafka uses a single plaintext broker, and DB bootstrap/migrations still need clean-volume integration coverage. |

## Prioritized delivery plan

### P0 — Establish a trustworthy ingestion baseline

1. Add deterministic unit tests for `KiteBinaryPacketDecoder` and `RawTickType`, covering each supported packet length, byte order, exact field values, truncated headers/payloads, unknown lengths, and envelopes whose payload offset is non-zero.
2. Verify packet layouts against the current Kite protocol documentation and packet captures. Resolve whether each supported index/full packet size is intentional before changing offsets or names.
3. Make malformed packets fail or quarantine according to an explicit policy; do not silently publish a partially decoded frame as if it were complete.
4. Separate decoder correctness tests from the Spring context test so they run without PostgreSQL, Redis, Kafka, Kite credentials, or Docker.

**Exit criteria:** packet layout tests pass; malformed input has an asserted outcome; the decoder test suite is repeatable without external services.

### P1 — Make persistence and deployments reproducible

1. Add repository and persistence integration tests against a clean TimescaleDB database, checking Flyway migration ordering, hypertable creation, and repository CRUD/upsert behavior.
2. Add local/dev/prod configuration overlays and production deployment secrets/identity policies.
3. Replace single-node plaintext Kafka and standalone Redis with secured, replicated production services or explicitly managed external equivalents.

**Exit criteria:** a clean environment can start from documented commands; migrations create the schema; integration tests verify persistence and restart behavior.

### P2 — Prove pipeline delivery and recovery semantics

1. Add Kafka contract tests for event keys, serialization, schema compatibility, and DLQ routing.
2. Test publisher failure, bounded buffering, spool-full behavior, replay idempotency, and checkpoint advancement under restart. The checkpoint database-write retry case is covered; the other cases remain open.
3. Add instrumented end-to-end tests across ingestion, normalization, quality checks, publication, and persistence.

**Exit criteria:** delivery, durability, and recovery guarantees are stated and verified under injected dependency failures.

### P3 — Enforce modular boundaries and measure performance

1. Add the `api` boundary only for externally exposed contracts and document allowed module dependencies.
2. Add architecture tests to prevent unintended cross-module dependencies.
3. Add representative throughput and allocation benchmarks for the decoder and hot path; optimize only against recorded baselines.
4. Verify archive format, object-store integration, checksums, and retention behavior in isolated integration tests.

**Exit criteria:** architecture rules pass and performance claims include reproducible benchmark inputs and results.

## Scope and compatibility notes

- Keep IV, Greeks, PCR, Max Pain, and forecasting outside this service.
- Do not infer packet layouts from payload lengths alone; protocol changes require fixtures and regression tests.
- Keep performance targets measurable. “Zero-GC” is not a safe blanket claim for a Java pipeline that constructs domain events; first isolate and benchmark the true hot path.
- Implement this plan in dependency order. The first code change should be the P0 decoder test harness and protocol verification, before production claims or optimizations.
