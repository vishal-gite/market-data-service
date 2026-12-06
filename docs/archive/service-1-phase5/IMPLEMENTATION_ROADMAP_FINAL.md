# Implementation Roadmap (Final)

Supersedes `PHASE_5_IMPLEMENTATION_ROADMAP.md` batch definitions where corrected by this pass. Order is unchanged in spirit but 5.1 is now split to reflect the new entities (§ below), and 5.2/5.5 are merged in sequencing because the batch derivation job (Part 1 of Correction Item C) serves both.

## Batch 5.1 — Dataset Model, Orchestration Foundation

**Scope**: create `research_datasets`, `research_dataset_revisions`, `research_dataset_constituents`, `dataset_processing_jobs`, `stale_candle_partitions` (5 new migrations); scaffold `DatasetProcessingJobService` (idempotency-key allocation, status transitions) with no Flink dependency yet.

**Reuse**: migration tooling/conventions, existing outbox-table pattern (Phase 4.3) as the template for `research_dataset_revision_publications`.

**New**: 5 tables, revision-number allocation logic, no-op-refresh content-hash check.

**DB changes**: as specified in `DATABASE_AND_KAFKA_CONTRACTS.md` §1-§5.

**Kafka changes**: none yet (topic added in 5.4).

**Flink changes**: none.

**Dependencies**: none internal; independent of Phase 4 runtime verification (pure schema + Spring service code).

**Risks**: revision-number race under concurrent writers — mitigated by `SELECT ... FOR UPDATE` row-locking (specified).

**Acceptance criteria**: unit tests for idempotent revision creation (concurrent allocation test), constituent dedup unique-constraint test, no-op-refresh hash-comparison test. **No runtime/Docker dependency** — fully unit/integration-testable with an embedded/Testcontainers Postgres, same as existing test infrastructure.

**Can proceed independently**: YES — this batch has zero Flink/Docker runtime dependency.

---

## Batch 5.2 — Flink Bounded Derivation Job (Timeframes 3m/10m/30m/1h/1d + parity)

**Scope**: new `DatasetDerivationJob` in `flink-datalake` module; implements session-aware bucketing (§1.3 of `TIMEFRAME_AND_CORRECTION_SEMANTICS.md`), reads 1m from Iceberg via bounded `IcebergSource`, writes derived timeframes back to Iceberg (append, new logical partitions by timeframe value — same table, per D2).

**Reuse**: `HistoricalCandleIcebergSchema`, existing Iceberg catalog bootstrap, existing checkpoint/Flink cluster deployment pattern.

**New**: session-aware bucket resolver (distinct from the existing epoch-floor `TimeFrameBucketResolver`), golden-fixture parity test suite (§1.5).

**Dependencies**: Batch 5.1 (writes `dataset_processing_jobs`/constituent rows on completion); reads existing archived Iceberg data (no Phase 4 blocker — Phase 4.3/4.4/4.5 runtime verification is about manifest reliability and compaction operationalization, not the raw archived data's existence, which the streaming job has been producing regardless).

**DB changes**: writes to tables from 5.1 only.

**Kafka changes**: none (reads Iceberg, not Kafka, for its primary input — it is a reprocessing job, not a stream consumer).

**Flink changes**: new job class, new bounded source config, partition-evolution DDL call against the Iceberg catalog (one-time, additive).

**Risks**: cross-module parity drift (mitigated by golden fixtures, §1.5); job runtime duration unknown at real data volumes (must be benchmarked).

**Acceptance criteria**: parity test suite passes against golden fixtures; integration test using a local/Testcontainers Flink MiniCluster + H2/embedded Iceberg catalog verifying output row counts and OHLCV correctness for a synthetic multi-day fixture including a gap and a special session. **Runtime validation required**: actual cluster submission via `flink run`, real Garage write, and real-data-volume duration are UNVERIFIED until Docker/Flink infrastructure is available — flagged, not blocking code completion.

**Can proceed independently**: partially — code/unit/integration tests YES; cluster submission validation NO (needs Docker).

---

## Batch 5.3 — Correction Reconciliation + Iceberg Snapshot/Manifest Maintenance Extension

**Scope**: (a) new Kafka consumer for `marketdata.candles.corrected` maintaining `stale_candle_partitions`; (b) extend `IcebergCompactionJob` with `ExpireSnapshots`/`RewriteManifests` stages (G6); (c) the equality-delete-then-append reconciliation logic in `DatasetDerivationJob` (or a sibling `CorrectionReconciliationJob` sharing its Iceberg access code) per `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` Part 2.

**Reuse**: existing `MarketEventEnvelope` dedup pattern for the new consumer; existing `IcebergCompactionJob` pipeline structure for the new maintenance stages.

**New**: stale-partition upsert consumer, equality-delete write path, expire-snapshots/rewrite-manifests stages.

**Dependencies**: Batch 5.1 (table), Batch 5.2 (shares Iceberg read/write scaffolding) — sequenced after 5.2 even though logically separable, to reuse code rather than duplicate Iceberg access setup.

**DB changes**: writes/updates `stale_candle_partitions` only.

**Kafka changes**: new consumer group on existing topic; no new topic.

**Flink changes**: compaction job gets two new maintenance stages; reconciliation logic added to the derivation job or a sibling job.

**Risks**: equality-delete correctness depends on exact `(instrument_token, trading_date, timeframe)` column availability/types in the existing Iceberg schema — must be verified compatible at implementation time (schema already has these columns per `HistoricalCandleIcebergSchema`, confirmed in this pass, so risk is low but not zero).

**Acceptance criteria**: integration test simulating a correction event, verifying old rows are equality-deleted and new rows appended within the same partition identity, with no duplicate rows queryable afterward. **Runtime validation required**: actual `ExpireSnapshots` behavior against a real multi-snapshot table, and actual equality-delete performance at scale — UNVERIFIED without Docker.

**Can proceed independently**: code/tests YES; full behavior verification NO (needs Docker/real Iceberg cluster).

---

## Batch 5.4 — Research Dataset Publication (Kafka) + Query/Discovery API

**Scope**: `research_dataset_revision_publications` outbox table + publisher (mirrors Phase 4.3 pattern exactly); new REST endpoints for metadata/discovery/coverage/quality-status categories (`API_SECURITY_AND_DATA_ACCESS.md` §2, first two rows only — bounded-query and export come in 5.5/5.6).

**Reuse**: Phase 4.3 outbox/retry/recovery-scheduler pattern wholesale; existing `ServiceApiTokenFilter` auth; existing controller/pagination conventions.

**New**: new topic `marketdata.historical.research-dataset-revision`, new controllers.

**Dependencies**: Batch 5.1 (data to expose), Batch 5.2/5.3 for revisions to actually exist with real content (functionally this batch's code can be built in parallel with 5.2/5.3 against fixture data, but meaningful end-to-end testing needs 5.2/5.3 complete).

**DB changes**: `research_dataset_revision_publications` table.

**Kafka changes**: new topic with explicit partition/retention config (fixing the G8 pattern proactively for the new topic).

**Flink changes**: none.

**Acceptance criteria**: publication reliability tests mirroring the existing Phase 4.3 test suite structure (retry on failure, idempotent `eventId`, recovery scheduler picks up stuck `PENDING` rows); REST endpoint tests for pagination and auth enforcement. **No Docker dependency** for the REST/outbox portion.

**Can proceed independently**: YES for outbox+API code; depends on 5.2/5.3 only for meaningful data, not for compilability/testability.

---

## Batch 5.5 — Bounded OHLCV/OI Query Endpoint (Direct Iceberg Read)

**Scope**: implement D1's direct-read path — new Spring service performing bounded `TableScan`s against the Iceberg catalog, enforcing the hard row/time-range cap, returning JSON.

**Reuse**: Iceberg Java API already used by `flink-datalake` (new dependency added to the **main app's** build file — currently absent there since the app has no Iceberg classpath dependency today, confirmed).

**New**: Iceberg-read dependency in main app `pom.xml`, new service + controller.

**Dependencies**: Batch 5.2 (meaningful multi-timeframe data to query), Batch 5.4 (auth/controller conventions already established).

**DB changes**: none (reads from `research_dataset_constituents` only to validate the request scope against known coverage before issuing the Iceberg scan — avoids scanning for data known not to exist).

**Kafka changes**: none.

**Flink changes**: none (this is a Spring-app-only read, not a Flink job, per D1).

**Acceptance criteria**: integration test against a local/embedded Iceberg catalog verifying partition pruning is actually used (query plan/scan-file-count assertion) and the cap is enforced (returns 400 beyond the cap). **Runtime validation required**: real-world query latency against production-scale Iceberg tables — UNVERIFIED without Docker/real data volume.

**Can proceed independently**: code/tests YES; latency validation NO.

---

## Batch 5.6 — Large Dataset Export (Async Parquet to Garage)

**Scope**: export job type in `dataset_processing_jobs`, writes Parquet to Garage, presigned URL generation, export status polling endpoint.

**Dependencies**: Batch 5.1 (job tracking), Batch 5.5 (shares Iceberg read code, just unbounded instead of capped), D3 parameters (REQUIRES OWNER APPROVAL — retention window, format variants) must be resolved before finalizing, though the mechanism can be built against reasonable defaults and adjusted later.

**Risks**: presigned URL TTL/security — must confirm Garage's presigned-URL support is actually available in the deployed Garage version (UNVERIFIED — not checked in this pass).

**Acceptance criteria**: integration test for export job completion + URL generation; manual verification that a generated URL is time-limited and scoped (cannot be used to list/access other objects). **Runtime validation required**: actual Garage presigned-URL behavior — UNVERIFIED without Docker/Garage runtime access.

**Can proceed independently**: partially; blocked on D3 parameter approval for final tuning, not for initial code.

---

## Batch 5.7 — Lineage Visibility and Observability

**Scope**: expose lineage (constituent → source job) via the discovery API; add Micrometer metrics for processing throughput/latency/failures, stale-partition backlog size, Kafka consumer lag on the new consumer, and the existing dataset-manifest-publication metrics pattern extended to the new outbox table.

**Dependencies**: all prior batches (nothing to observe before they exist).

**Risks**: D6 (dashboard/alerting backend existence) is unresolved — metrics can be emitted regardless, but whether anyone sees them in a dashboard is unverified.

**Acceptance criteria**: metrics present and asserted via Micrometer test registries in unit tests; no runtime dashboard verification claimed.

**Can proceed independently**: YES for metric emission code; dashboard/alerting integration depends on D6 resolution.

---

## Recommended implementation order

**5.1 → 5.2 → 5.3 → 5.4 → 5.5 → 5.6 → 5.7**, re-sequenced from the original document: 5.3 (correction reconciliation) now explicitly follows 5.2 rather than running in parallel with it, because it reuses 5.2's Iceberg read/write scaffolding (avoids duplicate setup code) — this is the one ordering change from the original roadmap, justified by the new evidence that corrections require building a revision/staleness concept essentially from scratch (G5, raised to Critical).

## Work that can proceed without Docker runtime verification

5.1 fully; 5.2/5.3/5.5/5.6 code and unit/integration-test portions (using embedded/Testcontainers substitutes where applicable); 5.4 fully (outbox+REST); 5.7 metric-emission code.

## Work that requires actual infrastructure validation before production rollout

Real Flink cluster submission and capacity (5.2/5.3/5.8 trigger mechanism), real Iceberg snapshot-expiry/equality-delete behavior at scale (5.3), real bounded-query latency (5.5), real Garage presigned-URL support (5.6), and whether any dashboard consumes the new metrics (5.7, tied to D6).
