# ADR-008: S1/S2/S3 Service Boundary

## Context
A single market-data platform could, in principle, be built as one monolith
or as multiple services split by data lifecycle stage. The platform is split
into three services with explicit, non-overlapping responsibilities.

## Decision
- **S1 (this service)**: acquisition, normalization, quality, ordering,
  candle aggregation, corrections, historical ingestion, Kafka distribution,
  operational + lake persistence, dataset assembly/query/export/lineage.
- **S2**: pricing, implied volatility, Greeks, options/futures/volatility/
  liquidity analytics.
- **S3**: feature engineering, feature serving, dataset/label generation for
  ML training.

S1 must never implement pricing, Greeks, feature computation, or forecasting
logic, even as a convenience shortcut.

## Rationale
- Keeps each service's correctness obligations bounded and independently
  testable/verifiable (S1's correctness is about data fidelity, not
  financial-model correctness).
- Avoids S1 becoming a bottleneck for every downstream analytical change —
  S2/S3 can evolve pricing models and features without touching the data
  acquisition/distribution layer.

## Consequences
- Any pricing/analytics/feature logic found inside S1 is either a
  mislabeled/legacy artifact or an explicitly-approved, explicitly-documented
  deviation — never assume it is intentional without a corresponding ADR.
- S1's "dataset" (a versioned OHLCV/OI slice) and S3's "dataset" (an ML
  feature/label training set) are different concepts that share a name —
  this is a known terminology collision; do not conflate them in
  cross-service documentation.

## Status
Accepted, enforced as a standing architectural rule. See
[`../01-overview/SCOPE_AND_BOUNDARIES.md`](../01-overview/SCOPE_AND_BOUNDARIES.md).
