# Database and Kafka Contracts (Final)

> **Implementation notes (Phase 5.1 remediation pass, added after initial implementation):**
> - **ID generation**: all PKs are assigned by application code (`UUID.randomUUID()`) rather
>   than `DEFAULT gen_random_uuid()` as shown below, to match the existing
>   `historical_backfill_jobs.job_id` convention already used elsewhere in this codebase. This
>   is a deliberate, accepted deviation from the literal DDL in this document, not an oversight.
> - **`research_datasets.timeframe_set`** is `VARCHAR(64)[]` in the actual migration (resolved
>   to match this document exactly; an earlier pass had implemented it as `VARCHAR(16)[]`).
> - **`stale_candle_partitions`** gained three columns not shown in §5 below, added to fix a
>   correctness gap found in audit (a genuinely new correction arriving while a partition was
>   `REPROCESSING` could be silently lost): `generation BIGINT NOT NULL DEFAULT 1` (bumped on
>   every *distinct* correction event, regardless of status), `claimed_generation BIGINT`
>   (captured when a job claims the row for reprocessing), and
>   `last_correction_event_id VARCHAR(128)` (the stable idempotency key used to tell a
>   duplicate redelivery of the same correction apart from a genuinely new one). See
>   `com.marketdata.historical.dataset.JdbcStaleCandlePartitionRepository` for the exact
>   semantics.
> - **`research_dataset_constituents`** gained a CHECK constraint tying `source_job_id`
>   nullability to `availability_status` (`AVAILABLE`/`MISSING_RECOVERABLE` require it;
>   `UNAVAILABLE_PROVIDER_LIMITATION`/`UNKNOWN` may omit it), enforcing at the DB level what
>   was previously only a documented convention.
> - **`stale_candle_partitions.status`** is `VARCHAR(32)`, not `VARCHAR(16)` as an earlier pass
>   had it. `VARCHAR(16)` could not even hold the column's own default value
>   (`'PENDING_REPROCESS'` is 17 characters) — every `markStale` call would have failed at
>   runtime. This was only caught once the H3 real-Postgres test path (embedded PostgreSQL +
>   actual Flyway `V19`-`V23` migrations) was exercised; the previous Testcontainers-based test
>   had never actually run against a real engine (aborted on Docker-unavailability), so the bug
>   was invisible to hand-copied inline-DDL tests that never ran either. See
>   `DatasetProcessingFoundationPostgresTest` javadoc for the full H3 test-path explanation.

Concrete DDL/contract proposals for Phase 5. All tables are **new and additive** — no existing migration is altered. Migration numbering continues from the last confirmed migration (`V18__dataset_manifest_publications.sql`), so these are proposed as `V19` onward (exact numbers to be assigned at implementation time, after checking for any migrations added since this analysis).

## 1. `research_datasets`

```sql
CREATE TABLE research_datasets (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_key             VARCHAR(256) NOT NULL,   -- deterministic, derived from scope definition (see below)
    instrument_scope        JSONB NOT NULL,           -- e.g. {"segment":"NFO-OPT","underlying":"NIFTY"}
    timeframe_set           VARCHAR(64)[] NOT NULL,   -- e.g. {1m,5m,15m,1d}
    provider_scope          VARCHAR(32),              -- nullable: specific provider, or NULL = canonical/any
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    latest_revision_number  INTEGER NOT NULL DEFAULT 0,
    UNIQUE (dataset_key)
);
CREATE INDEX idx_research_datasets_scope ON research_datasets USING GIN (instrument_scope);
```
- `dataset_key` is a deterministic hash/string built from `(instrument_scope, timeframe_set, provider_scope)` so the same logical scope always resolves to the same row (idempotent scope creation).
- `latest_revision_number` is maintained transactionally alongside revision inserts (see §2) to give O(1) "what's current" lookups without a correlated subquery.

## 2. `research_dataset_revisions`

```sql
CREATE TABLE research_dataset_revisions (
    id                        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    research_dataset_id       UUID NOT NULL REFERENCES research_datasets(id),
    revision_number           INTEGER NOT NULL,
    dataset_schema_version    INTEGER NOT NULL,
    covered_from              TIMESTAMPTZ NOT NULL,
    covered_to                TIMESTAMPTZ NOT NULL,
    completeness_status       VARCHAR(16) NOT NULL,   -- COMPLETE | PARTIAL
    output_content_hash       VARCHAR(64) NOT NULL,
    status                    VARCHAR(16) NOT NULL DEFAULT 'PENDING', -- PENDING | PUBLISHED | SUPERSEDED
    produced_by_job_id        UUID NOT NULL REFERENCES dataset_processing_jobs(id),
    created_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at              TIMESTAMPTZ NULL,
    UNIQUE (research_dataset_id, revision_number)
);
CREATE INDEX idx_revisions_dataset_status ON research_dataset_revisions (research_dataset_id, status);
```
- Immutability: application code must never `UPDATE` a row once `status = 'PUBLISHED'` except to transition it to `SUPERSEDED` (set once, by the next revision's publication, never reversed).
- `revision_number` allocation: `SELECT latest_revision_number + 1 FROM research_datasets WHERE id = ? FOR UPDATE`, then insert, then update `research_datasets.latest_revision_number` — all in one transaction, preventing gaps/races.

## 3. `research_dataset_constituents`

```sql
CREATE TABLE research_dataset_constituents (
    id                          BIGSERIAL PRIMARY KEY,
    research_dataset_revision_id UUID NOT NULL REFERENCES research_dataset_revisions(id),
    instrument_token            BIGINT NOT NULL,
    canonical_instrument_id     UUID NOT NULL,
    timeframe                   VARCHAR(8) NOT NULL,
    trading_date                DATE NOT NULL,
    availability_status         VARCHAR(32) NOT NULL,  -- AVAILABLE | MISSING_RECOVERABLE | UNAVAILABLE_PROVIDER_LIMITATION | UNKNOWN
    source_job_id                UUID NULL,              -- REFERENCES historical_backfill_jobs(id), nullable for UNKNOWN/UNAVAILABLE rows
    superseded_by_job_id         UUID NULL,              -- audit trail for dedup (see Versioning doc §5)
    record_count                 INTEGER NOT NULL DEFAULT 0,
    UNIQUE (research_dataset_revision_id, instrument_token, timeframe, trading_date)
);
CREATE INDEX idx_constituents_instrument_date ON research_dataset_constituents (instrument_token, trading_date);
```

## 4. `dataset_processing_jobs`

```sql
CREATE TABLE dataset_processing_jobs (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_type              VARCHAR(32) NOT NULL,   -- TIMEFRAME_DERIVATION | CORRECTION_RECONCILIATION | COMPACTION_EXTENSION
    research_dataset_id   UUID NULL REFERENCES research_datasets(id),  -- nullable for jobs not tied to one dataset (e.g. reconciliation)
    status                VARCHAR(16) NOT NULL DEFAULT 'RUNNING', -- RUNNING | COMPLETED | FAILED
    idempotency_key       VARCHAR(256) NOT NULL,
    started_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at          TIMESTAMPTZ NULL,
    failure_reason        TEXT NULL,
    UNIQUE (idempotency_key)
);
CREATE INDEX idx_processing_jobs_status ON dataset_processing_jobs (job_type, status);
```
- `idempotency_key` implements the key defined in `DATASET_VERSIONING_AND_LINEAGE.md` §4 (hash of source manifest set + job code version, or partition identity for reconciliation jobs).
- Status here is **independent** of `historical_backfill_jobs.status` and `research_dataset_revisions.status` — a processing job failing never mutates either of those.

## 5. `stale_candle_partitions`

Exact DDL as specified in `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §2.1 — reproduced here for completeness:

```sql
CREATE TABLE stale_candle_partitions (
    instrument_token      BIGINT NOT NULL,
    trading_date          DATE NOT NULL,
    timeframe             VARCHAR(8) NOT NULL,
    first_marked_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_marked_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    correction_count      INTEGER NOT NULL DEFAULT 1,
    status                VARCHAR(16) NOT NULL DEFAULT 'PENDING_REPROCESS', -- PENDING_REPROCESS | REPROCESSING | RECONCILED
    reconciled_at          TIMESTAMPTZ NULL,
    reconciled_by_job_id   UUID NULL REFERENCES dataset_processing_jobs(id),
    PRIMARY KEY (instrument_token, trading_date, timeframe)
);
CREATE INDEX idx_stale_partitions_status ON stale_candle_partitions (status);
```

## 6. Retention

- `dataset_processing_jobs`: retain 90 days of terminal (`COMPLETED`/`FAILED`) rows, matching the existing pattern for `historical_chunk_executions` cleanup if one exists (verify at implementation time — not confirmed in this pass); archive/delete via a scheduled job, not manually.
- `research_dataset_revisions`/`research_dataset_constituents`: **no automatic deletion** — these are the reproducibility record; superseded revisions are retained indefinitely (storage cost is rows of metadata, not the Iceberg data itself, which is independently compacted/expired per G6).
- `stale_candle_partitions`: `RECONCILED` rows retained for audit for 180 days, then archived (exact window: business decision, not pre-approved here).

## 7. Kafka contracts

### 7.1 New topic: `marketdata.historical.research-dataset-revision`

| Field | Value |
|---|---|
| Event name | `ResearchDatasetRevisionEvent` |
| Partition key | `research_dataset_id` (ensures ordering of revisions for the same dataset within a partition) |
| Schema | `{ eventId: UUID, eventType: REVISION_PUBLISHED \| REVISION_SUPERSEDED, researchDatasetId: UUID, revisionNumber: int, datasetSchemaVersion: int, completenessStatus: string, coveredFrom: Instant, coveredTo: Instant, outputContentHash: string, emittedAt: Instant }` — deliberately mirrors the existing `DatasetManifestEvent` shape/field-naming conventions for consistency. |
| `eventId` generation | Deterministic from `(researchDatasetId, revisionNumber, eventType)` — same pattern as the existing manifest event, enabling consumer-side dedup on retry/replay. |
| Versioning | A `schemaVersion` field on the Kafka envelope itself (event transport schema, distinct from `datasetSchemaVersion` which describes the dataset's row shape) — reuses the existing `MarketEventEnvelope`/`MarketEventSchemaRegistry` pattern already used for all other event types in this codebase. |
| Retry | Reuses the existing outbox-table + scheduled-recovery pattern from Phase 4.3 (`dataset_manifest_publications`) — a new `research_dataset_revision_publications` outbox table with the same shape (`job_id`→`research_dataset_revision_id`, `status`, `attempt_count`, `last_error`), not a novel mechanism. |
| DLQ | None exists for any topic in this system today (confirmed absent in exploration); Phase 5 does not introduce one in isolation — if a DLQ is desired it should be a platform-wide decision, not special-cased for this one topic (flagged, not solved here). |
| Consumer idempotency | Consumers (S2/S3, or internal reconciliation jobs) dedup on `eventId`, per existing convention. |

### 7.2 Existing topic reused unchanged: `marketdata.candles.corrected`

The new correction-reconciliation consumer subscribes to this **existing** topic (`KafkaCandleCorrectionEventPublisher`'s target, default `marketdata.candles.corrected`) as a new consumer group — no change to the topic, producer, or schema. This is additive consumption only.

### 7.3 Topic provisioning gap (G8) — resolved for the new topic, flagged for the old one

The new `marketdata.historical.research-dataset-revision` topic must have explicit partition count and retention configured in `KafkaTopicConfig` from day one (not left to broker auto-create defaults), using the same partition-count reasoning as other historical topics (reference existing config for `marketdata.historical.dataset-manifest` as the template, once G8 is separately fixed — fixing G8 itself for the *existing* topic is optional cleanup, not a hard Phase 5 dependency, and is listed as such in the roadmap).

## 8. Explicitly not duplicated

No new Kafka broker, no new topic for candle corrections (reused), no new topic for backfill job events (none needed — the new jobs are internal orchestration, not another market-data event stream), no replacement of `dataset_manifest_publications` (left fully intact; `research_dataset_revision_publications` is a parallel, structurally similar table, not a modification).
