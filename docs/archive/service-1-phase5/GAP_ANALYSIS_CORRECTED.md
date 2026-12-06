# Phase 5 — Gap Analysis (Corrected)

Supersedes severity/scope on overlapping items from `PHASE_5_GAP_ANALYSIS.md`; that document is retained for history. IDs are kept stable (G1-G10) where the underlying gap is unchanged, with corrections noted; three new gaps (G11-G13) are added from this pass's code verification.

| ID | Gap | Status | Severity | Correction |
|---|---|---|---|---|
| G1 | No production read path from Iceberg/Parquet back into any service | Confirmed unchanged | Critical | none |
| G2 | Only 1m/5m/15m timeframes have real aggregation; 3m/10m/30m/1h/1d are enum-only | Confirmed, **scope widened** | Critical | Previously framed as "need to add missing timeframes." Now also includes: no session-close flush exists for *any* timeframe, including the two implemented ones (5m/15m) — so even current production data can silently drop the final bucket of a trading day. |
| G3 | No multi-instrument research-dataset model | Confirmed unchanged | High | none |
| G4 | No dataset lineage graph beyond flat manifest fields | Confirmed unchanged | Medium-High | `DatasetManifest` is confirmed to be a **computed, non-persisted** record (see `CURRENT_STATE_VALIDATED.md` §5) — lineage cannot be "added as columns to the manifest table" because no such table exists; it must be a new persisted entity that references manifest-producing inputs (job IDs, coverage ledger rows) by value, not by foreign key into a manifest table. |
| G5 | No correction → Iceberg reconciliation | Confirmed, **mechanism gap deeper than stated** | Critical (raised from High) | Verification found **zero** sequence/version/watermark concept anywhere in the candle or correction model. The prior doc implied a watermark *might* exist informally; it does not. Any reconciliation design must introduce a revision concept from nothing — this is now the largest single piece of net-new modeling work in Phase 5, raised to Critical. |
| G6 | `IcebergCompactionJob` has no `expireSnapshots`/`rewriteManifests` | Confirmed unchanged | High | none |
| G7 | Iceberg table has no instrument/timeframe partitioning | **New framing — previously understated** | High (raised from Medium) | Prior doc discussed this as a "partition strategy decision" (D2) framed as open-ended. Verification shows the *current* partition spec is day-only on `bucket_start_time` with **no instrument dimension at all** — every query that filters by instrument must scan full daily partitions. This is a present-tense performance gap, not just a future design choice. |
| G8 | `marketdata.historical.dataset-manifest` topic has no explicit partition/retention provisioning in `KafkaTopicConfig` | Confirmed unchanged | Low-Medium | none |
| G9 | No early-closure session modeling | Confirmed, **explicitly out of scope** | Low (platform-wide, not Phase 5) | Deliberately not fixed in Phase 5 (see D5) — re-confirmed as a pre-existing calendar-module limitation, not something Phase 5 introduces or must solve. |
| G10 | `IcebergCompactionJobTest` is wiring-tested only, not behavior-verified in a real cluster | Confirmed unchanged | Medium | none |
| **G11** | **Canonical-identity-resolution instant mismatch between archive publisher (as of `bucketStartTime`) and manifest builder (as of `now`)** | **Confirmed by direct code comparison** | **High** | New: previously flagged as "an inconsistency to handle," now confirmed as a concrete, reproducible divergence with exact method citations (`HistoricalArchiveEventPublisher.java:65-70` vs `DatasetManifestService.java:108-120`). Any Phase 5 component that joins manifest output to archived Iceberg rows by canonical ID must not assume they agree. |
| **G12** | **No `dataset_manifest` table exists; manifest is a computed, non-persisted `DatasetManifest` record** | **New finding** | **High (design-blocking if unaddressed)** | Several Phase 5 roadmap items assumed a persisted manifest table could be extended with lineage/versioning columns. That assumption is false. Dataset versioning (`DATASET_VERSIONING_AND_LINEAGE.md`) must design a **new** persisted entity rather than "add a column." |
| **G13** | **Existing shared-secret service-to-service auth (`ServiceApiTokenFilter`) has no per-caller identity or scopes** | **New finding, downgrades D4 from "unverified" to "decided, with a known limitation"** | **Medium** | Auth exists and is adequate as an initial floor for same-trust-boundary S1→S2/S3 calls, but cannot express "S3 may read coverage metadata but not raw OHLCV" or similar scoping without extension. Flagged for the API design doc, not blocking Phase 5.1-5.5. |

## Gaps explicitly NOT found to be worse than previously stated

To keep this corrected analysis honest in both directions:
- The backfill engine, canonical identity point-in-time resolution (at the mapping level), and coverage ledger are all confirmed solid and reusable exactly as previously described — no new issues found there.
- Checkpointing configuration for the existing Flink streaming job is confirmed correctly configured (`EXACTLY_ONCE`, externalized checkpoints) — no gap.
- Authentication (G13 above) turned out to be a smaller gap than the prior document implied (it marked it fully unverified/possibly absent; it exists and is usable).

## Severity re-ranking (highest priority first)

1. G1 — no Iceberg read path (blocks the entire "supply data to S2/S3" objective)
2. G5 — no correction/revision concept (blocks correctness of any dataset built from corrected data)
3. G2 — missing timeframes + missing session-close flush (blocks dataset completeness claims)
4. G7 — no instrument partitioning (blocks query performance at any real scale)
5. G12 — no persisted manifest table (blocks naive "extend the manifest" implementation approaches)
6. G6 — no snapshot expiry (blocks long-term storage/metadata health)
7. G11 — identity-resolution instant mismatch (blocks lineage correctness)
8. G3 — no dataset model (blocks the Phase 5 deliverable itself)
9. G4 — no lineage graph (blocks reproducibility requirement)
10. G13 — auth has no scoping (blocks fine-grained access control, not blocking basic Phase 5.6)
11. G8 — topic provisioning gap (operational hygiene)
12. G10 — compaction behavior unverified (runtime-validation dependent, not a design gap)
13. G9 — early closure (explicitly out of scope)
