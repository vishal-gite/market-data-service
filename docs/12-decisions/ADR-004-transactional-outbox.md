# ADR-004: Transactional Outbox for Correction Publication

## Context
Corrections to previously published candles must reach Kafka reliably. The
original implementation published corrections via an `AFTER_COMMIT`
Spring event listener — fire-and-forget: if the publish attempt failed or the
process crashed between commit and publish, the correction event was
silently lost with no recovery path (rem-4.1).

## Decision
Persist a correction-outbox row (`candle_correction_outbox`, migration V25)
in the **same transaction** as the correction write itself. A fast-path
nudge (`dispatchNow`) attempts immediate publication; an independent
`@Scheduled` sweep (`CandleCorrectionOutboxDispatcher.sweepPending`) is the
actual crash-recovery mechanism, re-attempting any row left `PENDING`.

## Alternatives considered
- Keep `AFTER_COMMIT` fire-and-forget — rejected: no recovery after a crash
  or publish failure, violates "no silent data loss."
- Distributed/XA transaction across Postgres and Kafka — not pursued: Kafka
  does not natively support XA; would add significant complexity for a
  guarantee (exactly-once across stores) beyond what was required.

## Decision outcome
At-least-once delivery via a stable `correctionId` (consumers must treat
delivery as idempotent-safe, not exactly-once).

## Consequences
- Guarantees a crash after commit always leaves a recoverable outbox row.
- Requires consumers to handle duplicate correction events safely (they
  already must, given Kafka's own at-least-once semantics elsewhere).

## Status
Accepted, implemented, RUNTIME VERIFIED (rem-4.1).
