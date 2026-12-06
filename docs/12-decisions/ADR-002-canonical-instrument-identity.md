# ADR-002: Point-in-Time Canonical Instrument Identity

## Context
The same tradable instrument can have different provider-specific tokens
across brokers, and even the same broker's token-to-instrument mapping can
change over time (contract rollovers, re-listings). Naively keying data by
provider token breaks historical correctness when mappings change.

## Decision
Resolve every tick/candle to a **canonical instrument identity** via
versioned, point-in-time provider→canonical mappings: given a provider token
and an "as of" instant, resolve the mapping that was valid at that instant,
not the current mapping.

## Rationale
- Historical reprocessing (corrections, re-derivation) must use the mapping
  that was true *at the time the data was captured*, not today's mapping.
- Ambiguous/unresolved mappings must be classified explicitly rather than
  guessed — silently picking a mapping would corrupt canonical identity.

## Consequences
- Known gap (G11, `docs/archive/service-1-phase5/GAP_ANALYSIS_CORRECTED.md`):
  the archive publisher resolves identity as-of `bucketStartTime` while the
  manifest builder resolves as-of "now" — any component joining manifest
  output to archived rows by canonical ID must not assume they agree. Verify
  current code state before relying on this as fixed.
- Unresolved/ambiguous mappings must surface explicitly (logged, skipped) per
  [`../13-ai-enablement/CRITICAL_INVARIANTS.md`](../13-ai-enablement/CRITICAL_INVARIANTS.md).

## Status
Accepted, implemented. See [`../04-data-processing/NORMALIZATION_AND_IDENTITY.md`](../04-data-processing/NORMALIZATION_AND_IDENTITY.md).
