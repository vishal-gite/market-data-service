# Phase 5 — Implementation Roadmap (PROPOSED)

All batches below are **PROPOSED** and unimplemented, pending approval. Each specifies objective, reuse, missing functionality, proposed architecture, required changes, dependencies, risks, acceptance criteria, sequencing, and runtime-validation needs. Mandatory work is separated from optional optimization per batch.

---

## Batch 5.1 — Historical Processing Architecture & Orchestration

**Objective:** Establish the orchestration boundary and shared processing-job infrastructure (`DatasetProcessingJob`) that every later batch builds on.

**Reuse:** `BackfillTaskCoordinator`/`BackfillWorker` job-lifecycle conventions (states, audit records), `HistoricalCoverageGapDetectionService`, existing `BackfillAuditRecordFactory`-style shared-helper pattern.

**Missing functionality:** no `DatasetProcessingJob` concept exists; no mechanism exists to submit/track a non-ingestion processing job through the same observability conventions as backfill jobs.

**Proposed architecture:** new `DatasetProcessingJob` entity + repository + minimal coordinator (mirrors `BackfillTaskCoordinator` shape but with no provider-client/rate-limiting concerns), as detailed in `PHASE_5_PROCESSING_ARCHITECTURE.md` §1-4.

**Required code areas:** new package (e.g. `com.marketdata.historical.processing`), new job/coordinator/repository classes.

**Required DB changes:** new additive table `dataset_processing_jobs` (job id, type, status, input/output refs, config snapshot, timestamps).

**Required Kafka changes:** none mandatory for this batch alone (observability only); optional job-lifecycle event topic is deferrable.

**Required Flink changes:** none (orchestration only).

**Dependencies:** none upstream within Phase 5 (foundational batch); downstream batches 5.2/5.4/5.5 depend on this.

**Risks:** scope creep into re-implementing ingestion orchestration — mitigated by explicitly excluding provider calls/rate limiting from this job type's responsibilities.

**Acceptance criteria:** a `DatasetProcessingJob` can be created, tracked to a terminal state, and queried, independent of any ingestion job; failure of a processing job never mutates `BackfillJobProgress` state.

**Sequence:** first.

**Runtime validation:** unit/integration tests only; no Docker-dependent runtime behavior introduced by this batch alone.

**Mandatory vs optional:** entire batch mandatory (foundation for everything else).

---

## Batch 5.2 — Apache Flink Historical Processing Pipeline

**Objective:** Add a bounded-batch Flink read/derive path alongside the existing streaming archive job, without modifying it.

**Reuse:** `DataLakeArchiveJob`'s proven Kafka deserialization/validation/routing patterns (as a design template, not shared code, given the module's independent build — see `PHASE_5_DEPENDENCY_MATRIX.md`), `IcebergCatalogBootstrap`/`IcebergBootstrapConfig` for catalog access, existing JDBC-catalog-over-Postgres pattern.

**Missing functionality:** no bounded-batch Flink job exists; no read path from Iceberg for any downstream consumer exists (G1).

**Proposed architecture:** see `PHASE_5_TARGET_ARCHITECTURE.md` §4 Option B and `PHASE_5_PROCESSING_ARCHITECTURE.md` §5 — new bounded Flink job(s) reading Postgres 1m candles and/or Iceberg, deriving additional timeframes, writing to new Iceberg sibling tables/partitions.

**Required code areas:** new classes in `flink-datalake` module (new job entrypoint(s), reusing `iceberg`/`sink`/`serde` packages' conventions).

**Required DB changes:** coverage-ledger rows for new timeframe values (no schema change — additive rows only, per `PHASE_5_PROCESSING_ARCHITECTURE.md` §1).

**Required Kafka changes:** none for Iceberg-to-Iceberg derivation; if deriving from Postgres via a new Kafka-sourced path, reuses existing `marketdata.historical.archive` consumption pattern.

**Required Flink changes:** new job graph(s); confirm Compose wiring for submission (currently only `flink-datalake-job-submit` wires one job).

**Dependencies:** Batch 5.1 (processing-job tracking); Phase 4.4 runtime verification of the existing Flink/Iceberg/Garage stack is a **confirmatory dependency, not a blocking one** — this batch can be implemented and unit/integration-tested (as `DataLakeArchiveJobIntegrationTest` already demonstrates is possible without live Docker infra) but cannot be *operationally* validated until Phase 4.4's Docker-dependent verification is also performed.

**Risks:** introducing a second Flink job increases cluster scheduling complexity; Compose has no compaction-job scheduler today, so a third unscheduled job type compounds an existing operational gap (G7) rather than solving it — must be explicitly scheduled/triggered, not left as a manually-run jar like today's compaction job.

**Acceptance criteria:** a bounded Flink job can derive at least one new timeframe (e.g. 1h) from existing 1m data for a test date range, write it to Iceberg, and the result is verifiable by a MiniCluster-based integration test following the `DataLakeArchiveJobIntegrationTest` pattern.

**Sequence:** after 5.1; can proceed in parallel with 5.3.

**Runtime validation required:** real Garage/Postgres-JDBC-catalog write-then-read verification; real scheduling mechanism confirmation — both blocked on Docker availability, same as Phase 4.4/4.5.

**Mandatory vs optional:** the bounded-batch derivation mechanism is mandatory; the specific choice of "read from Iceberg vs. read from Postgres" as primary source is an optional/tunable implementation detail (either satisfies the acceptance criteria).

---

## Batch 5.3 — Parquet / Iceberg Optimization

**Objective:** Close G6 (snapshot expiry) and make an explicit, justified partition-strategy decision for new timeframe tables; do not duplicate Phase 4.4's compaction work.

**Reuse:** `IcebergCompactionJob`'s existing `RewriteDataFiles` wiring, `JdbcLockFactory` concurrency-safety mechanism, `HistoricalCandleIcebergSchema`/`IcebergCatalogBootstrap` table-creation pattern.

**Missing functionality:** `expireSnapshots`/orphan-file cleanup (G6); a confirmed partition/table strategy for 3m/10m/30m/1h/1d data (single table with `candle_interval` in the partition spec, vs. sibling per-timeframe tables).

**Proposed architecture:** extend `IcebergCompactionJob.buildMaintenancePipeline` with an additive `expireSnapshots` registration (same rate-limiting convention as the existing rewrite operation); decide table-per-timeframe vs. partition-column approach based on expected query patterns from Batch 5.6 (query-pattern analysis, not guesswork).

**Required code areas:** `flink-datalake/src/main/java/com/marketdata/datalake/job/IcebergCompactionJob.java`, `iceberg/HistoricalCandleIcebergSchema.java` (new schema for new table, if table-per-timeframe is chosen).

**Required DB changes:** none (Iceberg metadata only, not Postgres schema, except the JDBC catalog's own internal tables which Iceberg manages).

**Required Kafka changes:** none.

**Required Flink changes:** compaction job pipeline extension.

**Dependencies:** Batch 5.2 (new tables must exist before their maintenance strategy can be finalized/tested); carries the same Phase 4.4 operational-verification dependency as Batch 5.2.

**Risks:** `expireSnapshots` is destructive to historical Iceberg snapshots (time-travel queries) if retention is set too aggressively — retention window must be an explicit, reviewed configuration value, not a default copied blindly from an unrelated system.

**Acceptance criteria:** compaction pipeline includes both rewrite and expiry operations, buildable and lock-safe (mirroring `IcebergCompactionJobTest`'s existing wiring-test pattern extended to cover the new operation).

**Sequence:** after/parallel with 5.2.

**Runtime validation required:** real snapshot-count reduction under sustained load — same Docker dependency as Phase 4.4.

**Mandatory vs optional:** `expireSnapshots` addition is mandatory (closes a concrete correctness/growth gap); the table-per-timeframe vs. partition-column choice is a documented decision, not itself optional, but either resolution is acceptable engineering-wise — see `PHASE_5_DECISIONS_REQUIRED.md`.

---

## Batch 5.4 — Historical Research Dataset Engineering

**Objective:** Introduce the `ResearchDataset`/`ResearchDatasetConstituent` model (Section 2-3 of `PHASE_5_DATASET_MODEL.md`) and the assembly logic that builds one from existing manifests/coverage.

**Reuse:** `DatasetManifestService` (as the per-job manifest source, referenced not duplicated), `HistoricalCoverageGapDetectionService`, canonical identity resolution, the existing reliable-publication-outbox pattern (Phase 4.3) as the template for publishing dataset-ready events.

**Missing functionality:** the entire `ResearchDataset` model (G3); the `AVAILABLE`/`MISSING_RECOVERABLE`/`UNAVAILABLE_PROVIDER_LIMITATION` tri-state (G9); dataset-level completeness rollup logic.

**Proposed architecture:** see `PHASE_5_DATASET_MODEL.md` in full; a new `ResearchDatasetAssemblyService` queries existing manifests/coverage across the requested scope, classifies each constituent's availability (consulting provider-capability documentation — `docs/service-1-phase4/PHASE_4_PROVIDER_CAPABILITY_MATRIX.md` — to determine which gaps are `MISSING_RECOVERABLE` vs. structurally `UNAVAILABLE_PROVIDER_LIMITATION`), and persists + publishes the result.

**Required code areas:** new `com.marketdata.historical.dataset` (or similar) package; new service/repository classes; reuse of `DatasetManifestEventFactory`/outbox pattern for a new `ResearchDatasetEventFactory`/outbox.

**Required DB changes:** additive tables `research_datasets`, `research_dataset_constituents`, and (if the outbox pattern is reused) `research_dataset_publications`, mirroring V18's structure.

**Required Kafka changes:** new topic (e.g. `marketdata.historical.research-dataset-ready`), explicitly provisioned in `KafkaTopicConfig` from the start (avoiding repeating G8's omission).

**Required Flink changes:** none directly (this batch is a Postgres-resident metadata/orchestration layer); depends on Batch 5.2's output existing for non-1m timeframe constituents.

**Dependencies:** Batch 5.1 (processing-job tracking), Batch 5.2 (multi-timeframe data must exist for a dataset to reference it), existing Phase 4 manifest/coverage infrastructure (already implemented).

**Risks:** incorrectly classifying a `MISSING_RECOVERABLE` gap as `UNAVAILABLE_PROVIDER_LIMITATION` (or vice versa) silently misleads consumers — classification logic must be driven by documented provider-capability facts, never a heuristic guess; this is the highest-severity correctness risk in the entire roadmap given the master mandate's explicit "do not fabricate" emphasis.

**Acceptance criteria:** a `ResearchDataset` can be assembled for a real multi-contract scope, correctly reflects underlying manifest/coverage state, and correctly flags at least one genuinely-unavailable scenario (e.g. an expired option contract's data) as `UNAVAILABLE_PROVIDER_LIMITATION` rather than `MISSING`.

**Sequence:** after 5.1 and 5.2.

**Runtime validation required:** end-to-end assembly against a real multi-timeframe, multi-contract dataset in an environment with live backfilled data — partially achievable without Docker (unit/integration tests against embedded Postgres already used elsewhere in the test suite) but full-scale verification needs a real environment.

**Mandatory vs optional:** the tri-state availability model and completeness rollup are mandatory; any specific contract-selection-rule DSL beyond "explicit list" and "all expiries in range" is optional/extensible.

---

## Batch 5.5 — Multi-Timeframe Historical Dataset Preparation

**Objective:** Deliver the actual 3m/10m/30m/1h/1d candle data (closes G2) and the correction-reprocessing feedback loop (closes G5).

**Reuse:** `MultiTimeFrameAggregator`'s proven OHLC/volume/OI roll-up semantics (reused as the specification for batch derivation, see `PHASE_5_PROCESSING_ARCHITECTURE.md` §5-6), `CandleCorrectionEngine`/`KafkaCandleCorrectionEventPublisher` (consumed, not modified), `NseHolidayProvider`/`MarketSessionResolver`/`DerivativeExpiryResolver` for session-aware expected-count computation.

**Missing functionality:** all non-1m/5m/15m timeframe data; any correction-aware reprocessing trigger.

**Proposed architecture:** the Batch 5.2 Flink batch job(s) implement the actual derivation; a new lightweight correction-reconciliation consumer (Spring `@KafkaListener` on `marketdata.candles.corrected`, in the main app, not Flink) marks affected `(instrument, date, timeframe)` combinations as stale in a new tracking table, which a scheduled sweep (mirroring `HistoricalCoverageGapDetectionScheduler`'s existing convention) picks up to trigger bounded re-derivation.

**Required code areas:** new correction-reconciliation listener/service in the main app; Flink-side derivation job (shared with 5.2).

**Required DB changes:** additive `stale_timeframe_partitions` (or similarly named) tracking table keyed `(canonical_instrument_id, trading_date, timeframe, marked_stale_at, reprocessed_at)`.

**Required Kafka changes:** none new (reuses `marketdata.candles.corrected`); optionally a new `candle-reprocessing-request` topic if the correction listener and the Flink re-derivation job need to communicate asynchronously rather than both acting against the shared tracking table.

**Required Flink changes:** shared with Batch 5.2.

**Dependencies:** Batch 5.2 (derivation mechanism), Batch 5.1 (processing-job tracking for the reprocessing runs).

**Risks:** early-closure sessions (not modeled anywhere today) could cause incorrect `PARTIAL` coverage flags for those specific dates at non-1m timeframes — must be explicitly called out as a known limitation if not resolved before this batch ships (see `PHASE_5_DECISIONS_REQUIRED.md`).

**Acceptance criteria:** for a representative instrument/date range, all 8 `TimeFrame` values have real, coverage-ledger-tracked data; a simulated correction event measurably marks and triggers re-derivation of the affected partition only (not a full re-scan).

**Sequence:** after/parallel with 5.2; before 5.4 can claim multi-timeframe datasets are genuinely complete.

**Runtime validation required:** real end-to-end correction -> reprocessing timing and correctness under a live Kafka/Flink stack — Docker-dependent, same constraint as other batches.

**Mandatory vs optional:** delivering all 8 timeframes is mandatory per the master mandate's explicit list; the specific staleness-tracking table design is an implementation detail with reasonable alternative designs (optional specifics, mandatory capability).

---

## Batch 5.6 — Research Dataset Query and Access Layer

**Objective:** Deliver the read-only discovery/query API (closes G1/G10) described in `PHASE_5_API_DESIGN.md`.

**Reuse:** `HistoricalController`'s existing conventions (exception handling, DTO patterns, base path), `ResearchDataset`/`ResearchDatasetConstituent` model from Batch 5.4.

**Missing functionality:** entire API surface in `PHASE_5_API_DESIGN.md` §2; the underlying Iceberg read mechanism (G1, Option A per `PHASE_5_TARGET_ARCHITECTURE.md` §4).

**Proposed architecture:** new endpoints on `HistoricalController` (or a sibling controller) backed by a new `ResearchDatasetQueryService`, which reads `ResearchDataset`/constituent metadata from Postgres directly and delegates only the row-level `/data` endpoint to an Iceberg read client.

**Required code areas:** new controller/service classes; new Iceberg-read dependency added to the main Spring Boot app (first time the main app, not just `flink-datalake`, depends on Iceberg libraries — a notable build-dependency change requiring review).

**Required DB changes:** none beyond Batch 5.4's tables (query-only).

**Required Kafka changes:** none.

**Required Flink changes:** none (this batch is API-layer only).

**Dependencies:** Batch 5.4 (dataset model must exist to query); Batch 5.3/5.2 (Iceberg tables/partitions must be queryable, well-compacted for acceptable query latency).

**Risks:** adding an Iceberg client dependency to the main Spring Boot app increases its dependency surface and couples its library versions to `flink-datalake`'s Iceberg version — must be pinned/tested explicitly, not assumed compatible; large unbounded `/data` queries could exhaust app memory if pagination/bounding is not enforced at the service layer, not just the controller layer.

**Acceptance criteria:** a dataset can be discovered, its metadata/quality retrieved, and a bounded row-level data query served, all through documented REST endpoints, with pagination enforced for every list/row endpoint.

**Sequence:** after Batch 5.4; the large-result "export" mechanism (§4 of `PHASE_5_API_DESIGN.md`) can be deferred to a follow-up if cross-service integration requirements are not yet decided.

**Runtime validation required:** real query-latency measurement against a realistically-sized Iceberg table — cannot be meaningfully benchmarked without real data volume and Docker/Garage availability.

**Mandatory vs optional:** dataset discovery/metadata/quality endpoints are mandatory; the bulk-export mechanism design (direct-Iceberg-access vs. async-export-job) is explicitly an open decision, not a hard requirement of this batch's minimum acceptance criteria.

---

## Batch 5.7 — Dataset Lineage, Reproducibility & Observability

**Objective:** Close G4 (lineage graph) formally via `DatasetProcessingJob`'s `inputRefs`/`outputRefs` (already introduced in Batch 5.1/5.4) and add the operational observability the master mandate requires.

**Reuse:** `DatasetProcessingJob` (5.1), `ResearchDataset.canonicalMappingSnapshotRef` (5.4), existing metrics conventions (`observability/metrics/**`, `MetricConstants`) as the pattern template for new metrics.

**Missing functionality:** any dashboard/metric specifically for Flink checkpoint status, Kafka consumer lag on archive/manifest topics, compaction job status, dataset-publication failures, or Iceberg storage/file-size-distribution — none found in the existing observability code.

**Proposed architecture:** extend existing Micrometer-based metrics (`PublishingMetricsRecorder`/`MicrometerPublishingMetrics` pattern) with new gauges/counters for: dataset-processing-job success/failure counts and duration, dataset-publication outbox pending/failed counts (same pattern as Phase 4.3's manifest outbox, generalized), and — where feasible via Flink's own REST API/metrics reporter (not custom-built) — surfaced checkpoint/lag metrics rather than reinventing Flink's own monitoring.

**Required code areas:** new metrics-recording classes following the existing `observability` package conventions.

**Required DB changes:** none beyond what 5.1/5.4 already add (lineage is a byproduct of those tables' foreign-key references, not a separate graph store).

**Required Kafka changes:** none.

**Required Flink changes:** enabling/configuring Flink's built-in metrics reporter to an existing metrics sink (e.g. Prometheus, if already used elsewhere in the platform — confirm in `PHASE_5_DECISIONS_REQUIRED.md`), not a custom Flink-internal instrumentation.

**Dependencies:** Batches 5.1 and 5.4 (lineage fields must exist before they can be surfaced/queried); all other batches (observability is cross-cutting).

**Risks:** building bespoke Flink/Kafka observability instead of wiring existing operator tooling (Flink Web UI/REST API, Kafka consumer-group lag tools) would duplicate effort with no benefit — must confirm what metrics backend the platform already uses before designing new dashboards.

**Acceptance criteria:** given a `ResearchDataset`, its complete lineage (source manifests -> coverage rows -> processing job -> dataset) is traceable via stored foreign keys/refs alone, without needing to re-derive it from logs; key operational metrics (job failure counts, outbox pending counts, Flink checkpoint health) are exposed through the existing metrics mechanism.

**Sequence:** last — depends on every other batch's entities existing to have something to trace/observe.

**Runtime validation required:** live dashboard verification against a running Flink/Kafka/Postgres stack — Docker-dependent.

**Mandatory vs optional:** lineage traceability via stored refs is mandatory (explicit master-mandate requirement); the specific choice of metrics backend/dashboard tooling is an operational detail, optional in its specifics.

---

## Recommended implementation order

5.1 -> 5.2 -> 5.3 (parallel with 5.2 completion) -> 5.5 (parallel with late 5.2/5.3) -> 5.4 -> 5.6 -> 5.7.

Rationale: orchestration foundation first; storage/processing capability (including the actual missing timeframes) before the dataset-assembly layer that depends on it; query API after there is something real to query; lineage/observability last since it formalizes what every prior batch already produces.
