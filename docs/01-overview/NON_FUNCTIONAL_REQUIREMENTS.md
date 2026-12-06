# Non-Functional Requirements

These reflect the platform's stated targets (per the original architecture
mandate) alongside what is **actually configured/measured** today. Where no
measurement exists, this is stated explicitly rather than inferring a number —
see [`../10-performance/`](../10-performance/) for full detail and the
distinction between *approved requirement*, *proposed target*, and *current
configured capacity*.

| Category | Requirement | Current state |
|---|---|---|
| Latency | Low, predictable P99/P99.9 tick-to-publish latency | Not independently load-tested in this documentation pass; see [`../10-performance/PERFORMANCE_CHARACTERISTICS.md`](../10-performance/PERFORMANCE_CHARACTERISTICS.md) for what has actually been measured vs. architecturally expected. |
| Throughput | High sustained tick/candle throughput | No reproducible benchmark on file for this repository state; treat any throughput figure in historical docs (`docs/archive/`) as a theoretical estimate, not a measurement, unless explicitly marked verified. |
| Reliability | At-least-once Kafka delivery, no silent data loss | RUNTIME VERIFIED for the correction outbox (rem-4.1); general publication is at-least-once via idempotent producers, not exactly-once — see [`../06-api-contracts/KAFKA_TOPICS_REFERENCE.md`](../06-api-contracts/KAFKA_TOPICS_REFERENCE.md). |
| Ordering | Deterministic event ordering where required | Per-instrument ordering via partition key; correction ordering via sequence-based authoritative selection (rem-4.3), RUNTIME VERIFIED under concurrency. |
| Fault tolerance | Fast recovery after failure, restart-safe job tracking | RUNTIME VERIFIED for Flink job status polling / restart recovery (poller re-discovers running jobs by DB state, not in-memory state). |
| Scalability | Horizontal scalability of ingestion and historical processing | Flink parallelism is configurable (`DERIVATION_JOB_PARALLELISM`); a real run exposed a genuine resource-sizing finding (`NoResourceAvailableException` at parallelism 4 with only 2 task slots) — capacity planning must account for actual cluster sizing, not just code-level parallelism settings. |
| Correctness | Strong financial-data correctness: no fabricated values, no silent substitution | CRITICAL_INVARIANTS enumerated in [`../13-ai-enablement/CRITICAL_INVARIANTS.md`](../13-ai-enablement/CRITICAL_INVARIANTS.md); snapshot-pinned queries RUNTIME/CODE-level verified to avoid silently serving latest-HEAD data for a historical revision request. |
| Isolation | Live vs. historical workload isolation | Separate Flink jobs (streaming archive vs. bounded derivation); separate Iceberg read paths; no shared mutable state between live ingestion and historical processing. |
| Observability | Production-grade metrics/monitoring | Micrometer-based; see [`../10-performance/`](../10-performance/) and [`../13-ai-enablement/`](../13-ai-enablement/) — consumer-lag wiring is code-complete but not yet sampled against live traffic. |
| Security | Authenticated APIs, no exposed credentials | Bearer-token filter (`ServiceApiTokenFilter`/`WebSecurityConfig`) covers protected endpoints; see known-issue register for the unset-token fail-mode and unauthenticated actuator/auth endpoints. |

## Reading this document

Do not treat the "requirement" column as proof of production readiness at
that level. Every row's "current state" cell is the actual verification
status — read it, not the requirement text alone.
