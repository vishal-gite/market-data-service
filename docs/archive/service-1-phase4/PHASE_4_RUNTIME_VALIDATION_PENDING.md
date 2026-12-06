# Phase 4 — Runtime Validation Pending (Batches 4.4 & 4.5, and the 4.3 Reliability Follow-up)

Both batches below are **code-complete** (from Phase 3 and earlier Phase 4 work) but require a reachable Docker/Flink/Garage/TimescaleDB stack to confirm operationally. **Docker was unreachable in this sandbox throughout the entire Phase 4 implementation effort**, consistent with every previously-documented Testcontainers-gated test abort in this session. No code changes are proposed here — these are verification checklists for the next environment where Docker is available.

## Batch 4.4 — Iceberg Compaction Operationalization

**What exists:** `IcebergCompactionJob` logic is code-complete (small-file rewrite at a 512 MiB target, rate-limited to run at most once per 60 minutes).

**What is unverified:**
- Whether the job is actually invoked by a live scheduler/cron/trigger in a running deployment.
- Whether small-file count actually stabilizes under sustained ingestion load at the configured target/rate-limit.

**Verification steps for the next environment with Docker/Flink/Garage access:**
1. Confirm a scheduling mechanism exists and fires (k8s CronJob, Compose entry, or an internal trigger from `DataLakeArchiveJob`'s checkpoint count).
2. Run a sustained ingestion load and observe Iceberg table file counts/sizes before and after compaction windows.
3. Confirm no errors or lock contention during concurrent compaction runs (Phase 3 R10 already addressed lock initialization — confirm it holds under real concurrency).

**Acceptance criteria (from roadmap):** small-file count stabilizes under the configured target under realistic sustained load.

## Batch 4.5 — TimescaleDB Compression/Retention Policy Operational Verification

**What exists:** Migration V15 (from Phase 3 R11) adds `add_compression_policy` calls; an integration test was added but documented as "Docker-dependent execution remains pending" per the Phase 3 summary.

**What is unverified:**
- Whether the compression policies actually register and execute successfully against a live TimescaleDB instance.

**Verification steps for the next environment with Docker/TimescaleDB access:**
1. Apply all migrations against a live TimescaleDB instance.
2. Query `timescaledb_information.compression_settings` and `timescaledb_information.jobs` to confirm the policy is registered and has run without error.
3. Re-run the R11 integration test referenced in the Phase 3 summary in that environment.

**Acceptance criteria (from roadmap):** compression policies confirmed active via the information views; no errors in policy execution.

## Phase 4.3 Reliability Follow-up — Runtime Validation Pending

**What exists:** `dataset_manifest_publications` outbox table (migration `V18`), `JdbcDatasetManifestPublicationRepository`, `DatasetManifestService.publishReliably`/`retryPublication`, and `DatasetManifestPublicationRecoveryScheduler` are all code-complete and unit/mock-tested.

**What is unverified (Docker unreachable in this sandbox):**
- `JdbcDatasetManifestPublicationRepositoryPostgresTest`'s real-SQL assertions — the upsert-on-conflict behavior (`recordAttempt` incrementing `attempt_count` vs. inserting fresh), the partial retry index, and the `findRetryable` query's filtering — against an actual Postgres instance. This test class aborts at `@BeforeAll` with 0 tests run in this sandbox, exactly like the pre-existing `JdbcCoverageLedgerRepositoryPostgresTest`.
- A real Kafka broker outage causing an actual send failure, followed by the recovery scheduler successfully retrying and delivering against a live broker.
- Application-restart recovery: killing the process after `recordAttempt` persists a `PENDING` row but before the Kafka ack arrives, then confirming the recovery scheduler picks it up and completes it after restart.
- End-to-end confirmation that a Kafka consumer can dedup on the now-deterministic `eventId` across a genuine redelivery.

**Verification steps for the next environment with Docker/Kafka/Postgres access:**
1. Run `JdbcDatasetManifestPublicationRepositoryPostgresTest` directly against a live Postgres/Testcontainers instance and confirm all 6 cases pass.
2. Stop the Kafka broker, trigger a job completion (or call the manual publish endpoint), confirm the row is recorded `PENDING` then `FAILED`; restart Kafka and confirm the recovery scheduler transitions it to `PUBLISHED` within one sweep interval.
3. Kill and restart the application after a `recordAttempt` write but before Kafka ack; confirm the recovery scheduler resumes and completes the publication without creating a duplicate row.
4. Attach a real consumer and confirm it observes the same `eventId` for the retried event as for the original attempt.

**Acceptance criteria:** retries succeed without duplicate rows or duplicate logical publications; restart recovery completes a previously `PENDING` row; consumers can dedup via `eventId`.

## Why these were not forced through in this sandbox

Per the master prompt's non-negotiable rules, fabricating benchmark numbers or claiming operational verification without evidence is explicitly prohibited. Both items are genuinely blocked on external infrastructure (a Docker daemon), not on code readiness. No workaround (e.g., mocking TimescaleDB-specific SQL functions or Flink's distributed runtime) would produce a trustworthy result for these specific acceptance criteria, which are inherently about real infrastructure behavior under load — so they are reported as pending rather than simulated.
