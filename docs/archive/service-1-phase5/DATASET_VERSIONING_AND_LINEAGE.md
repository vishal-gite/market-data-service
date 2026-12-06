# Dataset Versioning and Lineage (Final)

Resolves Correction Item A. Grounded in confirmed fact (`CURRENT_STATE_VALIDATED.md` §5): there is **no persisted `dataset_manifest` table**; `DatasetManifest` is a computed record with a hardcoded `datasetVersion = 1` and no revision-increment mechanism today. This document defines the model Phase 5 introduces to fix that, without altering the existing computed manifest.

## 1. Four distinct concepts — definitions

| Concept | Definition | Changes when |
|---|---|---|
| `datasetSchemaVersion` | The **shape** of the dataset record/row format (which columns/fields exist, their types). An integer, incremented only on a breaking or additive structural change to the dataset's row schema (analogous to the existing `DatasetManifest.schemaVersion` / Iceberg `schema_version` field, but scoped to the *research dataset* row shape, not the manifest or archive row shape). | A new column is added/removed/retyped in the dataset's output format. Independent of data content. |
| `datasetVersion` (a.k.a. revision) | The **content generation** of a dataset for a fixed scope (same instrument set, timeframe set, date range). An integer, incremented every time the dataset is **regenerated with materially different output content** for the same scope. | New historical data becomes available for the same scope; a correction invalidates part of the previous revision; coverage improves from PARTIAL to COMPLETE. **Not** incremented for schema changes (that's `datasetSchemaVersion`) and **not** incremented for a no-op refresh (see §3). |
| `publicationAttempt` | A **delivery/retry counter** for announcing a specific `(datasetId, datasetVersion)` pair over Kafka — mirrors the existing `dataset_manifest_publications.attempt_count` pattern exactly. Not a content identity; multiple attempts for the same revision all describe the same data. | A publish attempt fails and is retried. Never implies new data. |
| `eventId` | A **deterministic, idempotent identifier** for one specific Kafka event instance, derived from `(datasetId, datasetVersion, eventType)` — same pattern as the existing `DatasetManifestEvent.eventId` generation from Phase 4.3, reused unchanged. | Recomputed identically every time the same `(datasetId, datasetVersion, eventType)` tuple is published, so retries/replays produce the same `eventId` (consumer-side idempotency key). |

These four must never be conflated into a single counter. The existing system's single mistake to avoid repeating: `DatasetManifest.datasetVersion` is currently a constant `1` masquerading as a real version — Phase 5's new `research_dataset_revisions.revision_number` must be a **real, monotonically increasing, DB-enforced** sequence per dataset scope.

## 2. Dataset identity model

- `research_datasets` row = one **scope**: a deterministic identity derived from `(instrument_scope_definition, timeframe_set, segment, provider_scope)` — NOT including date range, because date range is expected to grow over time within the same logical dataset (e.g. "NIFTY 1m/5m/15m candles" is one dataset whose covered range extends daily).
- `research_dataset_revisions` row = one **immutable, published snapshot** of that scope as of a generation run: carries `revision_number` (monotonic per `research_dataset_id`), `datasetSchemaVersion`, the covered date range *at the time of this revision*, `completeness_status`, and a reference to the `dataset_processing_jobs` row that produced it.
- Revisions are **immutable once published** (status moves to `PUBLISHED`). A later change (new data, correction, coverage improvement) never mutates a published revision row; it always produces a **new** revision row with `revision_number + 1`.

## 3. Behavior under each scenario

| Scenario | Effect |
|---|---|
| Dataset **scope** changes (e.g. adding a new instrument to "NIFTY options dataset") | This is a **new `research_datasets` row** (new scope identity), not a new revision of the old one. If the intent is "the same named dataset now covers more instruments," that is a deliberate product/versioning decision requiring explicit scope redefinition — not an automatic consequence of new data arriving. |
| **New historical data becomes available** (date range extends forward) | New **revision** of the same dataset scope: `revision_number + 1`, covered range extended, `datasetSchemaVersion` unchanged unless the row shape also changed. |
| **Existing candles are corrected** | The affected date/instrument/timeframe partitions are marked in `stale_candle_partitions` (§ below). The next derivation run that covers those partitions produces a **new revision** replacing the affected constituents; unaffected constituents are carried forward by reference (not recomputed), per the constituent-dedup rule in §5. |
| **Coverage improves from PARTIAL to COMPLETE** | New revision; `completeness_status` on the new revision reflects `COMPLETE`; the previous `PARTIAL` revision remains queryable as history (immutability — consumers that already pinned to `revision_number=N` are not silently changed under them). |
| **Dataset refreshed without scope change and without new data** (e.g. re-run after a bug fix in the derivation job itself with identical source data) | Allowed, but must produce a new revision **only if output content actually differs** (checked via a content hash — see §4). If the regenerated output is byte-for-byte/row-for-row identical to the latest published revision, **no new revision is created**; the job completes as a no-op against the existing revision. This prevents revision-number inflation from re-runs that change nothing. |

## 4. Idempotency keys

- **Derivation job idempotency key:** `(research_dataset_id, source_manifest_set_hash, derivation_job_version)` — a deterministic hash of the sorted set of contributing `(jobId, datasetVersion-of-manifest)` pairs plus the code version of the derivation logic. Re-running the same job with the same inputs and same code version must either (a) detect an existing matching revision and no-op, or (b) if forced, explicitly supersede it as a new revision with an explicit "reprocessed, no content change" reason recorded.
- **Revision creation key:** `UNIQUE (research_dataset_id, revision_number)` — DB-enforced, monotonic, no gaps allowed to be silently reused (use a Postgres sequence or `SELECT ... FOR UPDATE` on the parent row to allocate the next number transactionally).
- **Content-dedup key:** `output_content_hash` column on `research_dataset_revisions` (hash over the deterministic serialization of constituent summaries — row counts, min/max timestamps, per-constituent status — not the full data, for practical hashing cost). Used to implement the §3 no-op-refresh rule.

## 5. Source manifest deduplication (avoiding double counting)

A single `research_dataset_revisions` row may be built from multiple overlapping `historical_backfill_jobs`/coverage-ledger contributions (e.g. a job was retried, or two jobs cover overlapping date sub-ranges after a resume). The `research_dataset_constituents` table enforces:

- `UNIQUE (research_dataset_revision_id, instrument_token, timeframe, trading_date)` — one logical row per date/instrument/timeframe per revision, regardless of how many source jobs could have produced it.
- When two contributing manifests overlap on the same `(instrument_token, timeframe, trading_date)`, the derivation job deterministically prefers the **latest `jobCreatedAt`** contribution and records the superseded one in a `superseded_by_job_id` audit column rather than silently dropping it — this preserves lineage visibility without double-counting records.

## 6. Lineage persistence ordering

**Lineage must be persisted before the processing job is marked `COMPLETED`.** Concretely: the derivation job writes `research_dataset_constituents` rows (with full source-job references) in the **same database transaction** as flipping `dataset_processing_jobs.status` to `COMPLETED`; the Iceberg write itself happens first (external system), then the DB transaction commits lineage + job status atomically. If the DB transaction fails after the Iceberg write succeeds, the job is retried (idempotent re-derivation per §4) — this means a crash can produce an orphaned-but-harmless extra Iceberg data file (cleaned up by compaction/expiry), never a `COMPLETED` job with missing lineage.

**Processing failure is independent of ingestion-job status.** `dataset_processing_jobs` has its own status column separate from `historical_backfill_jobs.status`; a backfill job remains `COMPLETED` regardless of whether a later derivation job that consumes its output succeeds or fails. This mirrors the existing system's own separation between backfill job status and dataset-manifest-publication status (Phase 4.3 pattern), applied consistently to the new processing layer.

## 7. What is explicitly NOT solved by this document

- The canonical-identity "as of now" vs. "as of bucketStartTime" divergence (G11) is not fixed here; new code follows the "as of data's own timestamp" rule per `TARGET_ARCHITECTURE_FINAL.md` §3, but the existing `DatasetManifestService` behavior is untouched.
- Cross-dataset lineage (e.g. "this feature dataset in S3 was built from this research dataset revision") is out of S1's scope — S1 publishes revision identity (`research_dataset_id`, `revision_number`) on the Kafka event; S3 is responsible for recording its own consumption-side lineage.
