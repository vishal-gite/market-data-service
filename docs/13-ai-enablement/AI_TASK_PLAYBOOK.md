# AI_TASK_PLAYBOOK.md

How to approach common task types in this repository. For every task type:
read the listed context first, inspect the listed components, preserve the
listed invariants, and run the listed tests before declaring done.

## Bug fixing
- **Read first**: [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
  (it may already be tracked), the relevant subsystem doc under
  `docs/04-data-processing/` or `docs/02-architecture/`.
- **Inspect**: the failing class + its direct tests; trace the actual
  execution path (don't assume behavior from a class name).
- **Preserve**: [`CRITICAL_INVARIANTS.md`](CRITICAL_INVARIANTS.md).
- **Test**: the existing test for that class plus the full module regression
  (`mvn test` for the main module and/or `flink-datalake`).

## New functionality
- **Read first**: [`../01-overview/SCOPE_AND_BOUNDARIES.md`](../01-overview/SCOPE_AND_BOUNDARIES.md)
  to confirm the feature actually belongs in S1.
- **Inspect**: [`CODEBASE_NAVIGATION.md`](CODEBASE_NAVIGATION.md) for the
  right subsystem; the existing pattern for similar functionality (e.g. reuse
  the outbox pattern for new reliable-publication needs, rather than
  reinventing it).
- **Preserve**: service boundaries (ADR-008), existing Kafka/REST contracts
  unless explicitly versioned.
- **Test**: add focused tests for the new behavior; run full regression.

## Provider integration changes
- **Read first**: [`../03-data-providers/`](../03-data-providers/) for the
  specific provider, including its capability matrix and field mapping.
- **Inspect**: the shared provider abstraction (do not special-case a new
  provider directly in shared code paths — this is the exact anti-pattern
  rem-4.2 fixed for Kite).
- **Preserve**: single-active-live-broker policy (ADR-001) unless explicitly
  asked to change it; provider provenance (Critical Invariant 5).
- **Test**: provider-specific unit tests + full regression.

## Database changes
- **Read first**: [`../05-data-platform/MIGRATION_HISTORY.md`](../05-data-platform/MIGRATION_HISTORY.md),
  [`../05-data-platform/DATA_DICTIONARY.md`](../05-data-platform/DATA_DICTIONARY.md).
- **Inspect**: existing migration numbering (next `V<N>`); whether an
  additive approach (new table/nullable column) suffices — it almost always
  should.
- **Preserve**: additive-only migrations; never alter/drop existing
  historical data destructively (the V13 `MIN(uuid)` incident shows real-
  Postgres type gaps aren't caught by H2-only tests — verify against real
  Postgres before considering a migration "done").
- **Test**: run the migration against a real or embedded-Postgres-backed
  test, not only H2, when the migration uses any non-trivial type/aggregate.

## Kafka contract changes
- **Read first**: [`../06-api-contracts/KAFKA_TOPICS_REFERENCE.md`](../06-api-contracts/KAFKA_TOPICS_REFERENCE.md),
  [`CHANGE_IMPACT_GUIDE.md`](CHANGE_IMPACT_GUIDE.md).
- **Inspect**: current event schema/version; whether S2/S3 consumers exist
  for the topic being changed.
- **Preserve**: backward compatibility for existing consumers, or version
  the event type explicitly.
- **Test**: publisher/consumer unit tests; confirm delivery semantics claims
  remain accurate (never silently claim exactly-once).

## Performance optimization
- **Read first**: [`../10-performance/`](../10-performance/) — establish
  what is actually measured vs. assumed before changing anything.
- **Inspect**: the specific bottleneck with a real measurement, not
  intuition.
- **Preserve**: correctness invariants above throughput — never trade
  correctness for speed without explicit approval.
- **Test**: before/after benchmark if a reproducible one exists; otherwise
  state explicitly that no benchmark exists rather than claiming one.

## Test implementation
- **Read first**: [`../08-testing/TESTING_STRATEGY.md`](../08-testing/TESTING_STRATEGY.md).
- **Inspect**: existing test conventions for the subsystem (unit vs.
  `*PostgresTest` vs. MiniCluster-based Flink tests).
- **Preserve**: do not write a test with zero assertions and call it done
  (KI-08 is exactly this mistake, already present in the codebase — don't
  repeat it).

## Runtime troubleshooting
- **Read first**: [`../11-knowledge-base/TROUBLESHOOTING_FAQ.md`](../11-knowledge-base/TROUBLESHOOTING_FAQ.md),
  [`../09-operations/RUNBOOKS.md`](../09-operations/RUNBOOKS.md).
- **Inspect**: actual logs/metrics, not assumed behavior.

## Security remediation
- **Read first**: [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
  (KI-01 through KI-03 are existing security-relevant gaps).
- **Preserve**: Critical Invariant 13 (never expose credentials).

## Documentation updates
- **Read first**: [`DOCUMENTATION_MAINTENANCE.md`](DOCUMENTATION_MAINTENANCE.md).
- **Preserve**: source-of-truth precedence (code/config/migrations/runtime
  evidence over prior docs); update the requirement-traceability matrix if a
  status actually changed.
