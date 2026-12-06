# Lessons Learned

Consolidated from the historical phase-by-phase implementation effort
(`docs/archive/`) and this session's own Docker-runtime verification passes.

## Testing strategy

- **H2/embedded-Postgres tests can hide real-Postgres-only defects.** The
  `V13__candle_canonical_identity.sql` migration used `MIN(uuid)`, which
  PostgreSQL has no built-in aggregate for — this passed every H2-backed test
  for an extended period and was only caught when the real Flyway chain was
  run against a real Dockerized TimescaleDB instance. Lesson: any migration
  touching non-trivial types/aggregates needs at least one real-Postgres run
  before being considered verified, not just an embedded/compatible-engine
  pass.
- **"Tests run: 0" is not verification.** Several `*PostgresTest` files exist
  as scaffolding with zero `@Test` methods and must not be read as passing
  coverage — always check the actual assertion count, not just "0 failures."
- **Empty-result runtime passes prove the empty-result code path, nothing
  more.** A real Flink cluster run that touches zero matching rows correctly
  proves infrastructure wiring (Flink submission, Iceberg catalog access,
  Garage S3 I/O) but does not prove OHLCV aggregation correctness at
  real data volumes — these are different claims and must be labeled
  distinctly in status tracking.

## Concurrency and idempotency

- **`Map#computeIfAbsent` silently fails to cache `null` results** — a real
  bug found while writing lineage tests: a cache keyed directly to a nullable
  lookup result re-queried the repository every time the result was absent,
  defeating the caching intent without throwing any error. Wrap nullable
  cached values in `Optional`.
- **Non-consecutive duplicate delivery (A, B, A) is a distinct case from
  simple consecutive duplicates.** A partition-staleness tracker that only
  compared against the *last* correction event ID failed to recognize a
  redelivered-after-B event A as a duplicate. Deduplication must check full
  history (a durable per-key ledger), not just the most recent state.
- **Durable operation identity makes retries safe no-ops.** Recording an
  operation ID in the Iceberg snapshot summary and checking
  `isOperationAlreadyCommitted` before any writing work begins is what makes
  a crash-then-retry genuinely idempotent, rather than merely "unlikely to
  double-write."

## Infrastructure and resource sizing

- **Code-level parallelism settings are not the same as cluster capacity.** A
  real Flink submission with `parallelism=4` failed immediately
  (`NoResourceAvailableException`) against a dev compose topology with only
  2 task slots. Always validate requested parallelism against actual
  available slots, especially when documentation or defaults imply a higher
  number is safe.
- **A Parquet writer that never receives rows never creates a file.**
  `ParquetFileWriter` opens lazily on first row write — an export path must
  explicitly special-case the zero-row scenario (skip write/upload) rather
  than assuming a file always exists after a "write" call completes.

## Documentation and process

- **Fragmented, phase-numbered documentation accumulates faster than it gets
  consolidated.** ~95 markdown files accumulated across 7+ overlapping audit/
  phase efforts, many explicitly superseding earlier ones without removing
  them. The "supersedes X" convention preserved history but made "what is
  true right now" progressively harder to answer without reading tracker
  documents end-to-end. This restructuring consolidates the current state
  into `docs/01-13` and moves phase-specific history into `docs/archive/`.
- **Stale documentation must never be trusted over source code and runtime
  evidence.** Repeated corrections across phase documents (`*_CORRECTED`,
  `*_FINAL`, "Correction Item" callouts) all originated from re-verifying
  against actual code/migrations rather than trusting an earlier document's
  claim. This principle is now a standing rule — see
  [`../13-ai-enablement/AI_TASK_PLAYBOOK.md`](../13-ai-enablement/AI_TASK_PLAYBOOK.md).
