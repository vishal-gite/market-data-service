# ADR-005: Iceberg RowDelta for Atomic Correction Replacement

## Context
When a correction arrives for already-archived candle data, the lake must
replace the superseded rows with corrected ones atomically — partial
replacement (old row deleted, new row not yet committed, or vice versa)
would expose inconsistent data to any concurrent reader.

## Decision
Use Apache Iceberg's `RowDelta` API (`IcebergRowDeltaWriter.replace(...)`) to
atomically add/remove rows in a single table commit, with:
- Durable operation identity (recorded in the snapshot summary) so retries
  after a crash/timeout are safe no-ops.
- Conflict detection (`conflictDetectionFilter`, `validateNoConflictingDataFiles`/
  `validateNoConflictingDeleteFiles`, `validateFromSnapshot`) with bounded
  retry against fresh table state.
- Sequence-based authoritative candidate selection before the commit, with
  explicit ambiguity exceptions rather than silent guessing.

## Alternatives considered
- Full partition rewrite per correction — rejected: unnecessarily expensive
  for single-candle corrections.
- Soft-delete/append-only with "latest wins" read-time filtering — rejected:
  pushes correctness logic to every reader instead of guaranteeing it once
  at write time.

## Consequences
- RowDelta writes require careful partition/schema-evolution handling
  (recomputed fresh on every retry attempt) to remain safe as the table
  evolves.
- Proven under real 2-thread concurrency testing to converge on the correct
  highest-sequence row with zero corruption.

## Status
Accepted, implemented, RUNTIME VERIFIED (rem-4.3/4.4). See
[`../02-architecture/flink-iceberg/ICEBERG_TABLE_DESIGN.md`](../02-architecture/flink-iceberg/ICEBERG_TABLE_DESIGN.md).
