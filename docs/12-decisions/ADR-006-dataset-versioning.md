# ADR-006: Content-Hashed Immutable Dataset Revisions

## Context
Research datasets built from the lake must be reproducible — S2/S3 need to
know that "revision 3 of dataset X" always means the exact same data, and
need a way to detect when a recomputation produced no meaningful change
(avoiding spurious revision churn and redundant downstream reprocessing).

## Decision
Make each dataset revision **immutable** once published, identified by a
**deterministic content hash** over its constituents. Recomputing a dataset
that would produce an identical hash is a **no-op refresh** — no new
revision is published, no new Kafka event is sent.

## Rationale
- Immutability + revision numbers give S2/S3 a stable reference for lineage
  and historical queries (a given revision's data never changes under them).
- Content hashing avoids the earlier gap (G12,
  `docs/archive/service-1-phase5/GAP_ANALYSIS_CORRECTED.md`) where
  `DatasetManifest` was a computed, non-persisted record with a hardcoded
  `datasetVersion = 1` and no real revision-increment mechanism.

## Consequences
- Every historical query must resolve and pin to a specific revision's
  snapshot — never silently serve latest-HEAD data for an older revision
  request (see [`../13-ai-enablement/CRITICAL_INVARIANTS.md`](../13-ai-enablement/CRITICAL_INVARIANTS.md)).
- Row-locked revision-number allocation and constituent deduplication are
  required to make concurrent publish attempts safe.

## Status
Accepted, implemented, CODE-LEVEL VERIFIED. See
[`../04-data-processing/DATASET_VERSIONING_AND_LINEAGE.md`](../04-data-processing/DATASET_VERSIONING_AND_LINEAGE.md).
