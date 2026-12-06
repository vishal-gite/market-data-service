# Phase 5 — Gap Analysis

Builds directly on `PHASE_5_CURRENT_STATE_ANALYSIS.md`. Each gap below states the evidence, the concrete consequence if unaddressed, and a severity. No remediation code is proposed here — see `PHASE_5_TARGET_ARCHITECTURE.md` / `PHASE_5_IMPLEMENTATION_ROADMAP.md`.

## G1 — No read/query path out of Iceberg/Parquet (Critical)

**Evidence:** `DataLakeArchiveJob` only writes; the only Iceberg reads found are inside test code (`IcebergCatalogBootstrapTest`, `DataLakeArchiveJobIntegrationTest`). No REST/gRPC/JDBC endpoint in the main application queries the Iceberg table.

**Consequence:** S2/S3 have no supported way to consume historical research datasets from the data lake today — Batch 5.4 (dataset engineering) and Batch 5.6 (query API) cannot be considered complete platform capability without this. This is the single biggest blocker to the platform's stated Phase 5 objective ("supply reliable data to Service 2 and Service 3").

**Severity:** Critical — blocks the primary stated objective of Phase 5.

## G2 — Only 1m/5m/15m candles exist; 3m/10m/30m/1h/1d are enum values with no data behind them (High)

**Evidence:** `MultiTimeFrameAggregator` only rolls up 5m and 15m from 1m; no aggregation code was found for 3m, 10m, 30m, 1h, or 1d, in either the live streaming path or any historical/batch path. `TimeFrame` nonetheless advertises all 8 values, and the historical candle/coverage REST endpoints accept any of them as a query parameter — meaning a caller can request `30m` candles and the endpoint will execute against a table that was never populated at that granularity (returning an empty result, not an error).

**Consequence:** Batch 5.5 as scoped ("prepare 1m through daily") requires building timeframe derivation that does not exist for 5 of 8 declared timeframes. This is not an optimization — it is foundational missing functionality masquerading as "already generalized" because the enum and API already accept the values.

**Severity:** High — silently returns empty results today for unimplemented timeframes rather than failing loudly; must be fixed before any multi-timeframe dataset claims research consumers.

## G3 — No standardized multi-instrument "research dataset" unit (High)

**Evidence:** `DatasetManifest` is scoped to exactly one `(instrumentToken, timeframe, fromTimestamp, toTimestamp)` per backfill job. There is no entity representing "all NIFTY weekly option contracts for a quarter at 5m" or any other research-shaped collection.

**Consequence:** Batch 5.4's objective (standardized index/futures/options research datasets with contract/expiry/strike/CE-PE dimensions) has no existing model to extend — it must be designed from scratch, referencing (not duplicating) per-job manifests as provenance.

**Severity:** High — core to Phase 5's distinguishing objective (this is what makes it a "research dataset" phase rather than a repeat of Phase 4).

## G4 — No dataset lineage graph; manifest lineage is flat and job-scoped (Medium)

**Evidence:** `DatasetManifest` records `jobId`, `provider`, `canonicalInstrumentId`, coverage/counts, and generation time — but no field models "this dataset was built from manifests X, Y, Z" or "this dataset used canonical-mapping-version N and coverage-ledger-state-as-of T". There is no `processing_job` concept distinct from the ingestion `job_id` already present.

**Consequence:** Batch 5.7's reproducibility objective (tracing a research dataset back to exact source inputs, mapping versions, and processing config) cannot be met by the current manifest alone; a new, additive lineage model is required that composes with, not replaces, the existing manifest.

**Severity:** Medium — does not block initial dataset delivery, but blocks reproducibility guarantees explicitly required by the master mandate.

## G5 — No automated feedback from candle corrections into archived/Iceberg data (Medium)

**Evidence:** `CandleCorrectionEngine` + `KafkaCandleCorrectionEventPublisher` update the OLTP `market_candles_1m` table and emit a `CANDLE_CORRECTED` event; no consumer of that event was found that re-publishes a corrected record to `marketdata.historical.archive` or triggers Iceberg re-write/compaction.

**Consequence:** Once a 1m candle is archived into Iceberg and later corrected in Postgres, the Iceberg copy silently diverges from the OLTP system of record, with no mechanism to detect or reconcile the divergence. Research datasets built from Iceberg could use stale/incorrect candles indefinitely.

**Severity:** Medium-High for data integrity (violates "strong financial-data correctness" objective #14), but bounded in practice by how frequently corrections occur; must be explicitly addressed in the target architecture, not silently left open.

## G6 — Iceberg maintenance is incomplete: no snapshot expiry/retention (Medium)

**Evidence:** `IcebergCompactionJob.buildMaintenancePipeline` registers `RewriteDataFiles` only; no `expireSnapshots` (or equivalent orphan-file-cleanup) operation was found.

**Consequence:** Table metadata and retained snapshot data will grow unbounded over time, even if small-file compaction keeps data-file counts healthy — contradicting the roadmap's own "metadata growth" and "retention policies" analysis requirement for Batch 5.3.

**Severity:** Medium — not urgent at current (small/sandbox) data volumes, but compounds over time and is cheap to add alongside existing compaction wiring.

## G7 — Compaction and the whole Flink/Iceberg/Garage pipeline are operationally unverified (High, but explicitly a Phase 4 carryover, not new)

**Evidence:** `IcebergCompactionJobTest` exercises graph construction and JDBC-lock behavior only, against an H2-backed catalog — it does not execute compaction against a real Flink MiniCluster, nor verify file counts shrink. Docker is unavailable in this sandbox, so none of this can be newly verified here either.

**Consequence:** Phase 5 work that assumes "compaction keeps the lake healthy at scale" is building on an explicitly unverified assumption. This gap is already tracked in `docs/service-1-phase4/PHASE_4_RUNTIME_VALIDATION_PENDING.md` (Batch 4.4) and is *not* re-litigated here — Phase 5 must simply treat it as an open dependency (see `PHASE_5_DEPENDENCY_MATRIX.md`), not silently assume it is resolved.

**Severity:** High impact if wrong, but out of Phase 5's remediation scope per the master mandate's explicit "do not duplicate Phase 4.4" instruction — tracked as a dependency, not a Phase 5 deliverable.

## G8 — No dataset-manifest Kafka topic configuration entry in `KafkaTopicConfig` (Low)

**Evidence:** `marketdata.historical.dataset-manifest` is referenced via `KafkaTopicProperties.datasetManifest()` and used by the publisher, but no explicit partition/retention/cleanup-policy entry for it was found in `KafkaTopicConfig`'s topic-creation list (unlike the other topics, which have explicit partition/RF/retention values).

**Consequence:** The manifest topic likely falls back to Kafka broker auto-create defaults (or an environment-level default), which is inconsistent with every other topic in the platform being explicitly provisioned — a minor operational-consistency gap, not a correctness risk by itself.

**Severity:** Low — cosmetic/operational-consistency gap; worth fixing alongside other Phase 5 Kafka changes (Batch 5.4/5.7) rather than as standalone work.

## G9 — Options/derivative contract-history limitations are a provider constraint, not a code gap, but must be explicitly modeled (High, design constraint not defect)

**Evidence:** Per the master mandate's explicit instruction and prior Phase 4 provider-capability analysis (`PHASE_4_PROVIDER_CAPABILITY_MATRIX.md`, `docs/HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md`), expired options contract history is not retrospectively available at exact-strike granularity from Kite/Dhan/Angel in the general case, and Dhan's "rolling option" is ATM-relative, not an arbitrary exact-strike historical retrieval mechanism.

**Consequence:** Any Phase 5 research-dataset design that implicitly assumes "we can backfill any historical option contract's history on demand" will fail silently or produce fabricated/interpolated data unless the dataset model has an explicit "coverage unavailable due to provider limitation" representation (directly analogous to Phase 4.3's `MissingDataEvaluationStatus` fix, generalized to the dataset level).

**Severity:** High as a design constraint — must shape the Batch 5.4 dataset model from the outset; this is a "do not fabricate" correctness requirement, not an optional nicety.

## G10 — No query/discovery API exists at all (confirms G1 from the API-surface angle) (High)

**Evidence:** `HistoricalController`'s existing endpoints query Postgres-resident candles/coverage/manifests only; none target Iceberg or a multi-instrument dataset concept. `docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md` exists as a contract *proposal* but (per the current-state analysis) its detailed content was not independently verified as implemented — it should be read as the starting point for Batch 5.6 API design, not as already-built capability.

**Severity:** High — same root issue as G1, listed separately because the remediation (a new controller/service layer) is a distinct implementation concern from the storage-engine read path (G1).

## Gap summary table

| ID | Gap | Severity | Batch(es) affected |
|---|---|---|---|
| G1 | No Iceberg/Parquet read path | Critical | 5.4, 5.6 |
| G2 | Missing 3m/10m/30m/1h/1d candle generation | High | 5.5 |
| G3 | No multi-instrument research dataset model | High | 5.4 |
| G4 | No dataset lineage graph beyond flat manifest fields | Medium | 5.7 |
| G5 | No correction -> archive/Iceberg feedback loop | Medium-High | 5.1, 5.2, 5.5 |
| G6 | No Iceberg snapshot expiry/retention | Medium | 5.3 |
| G7 | Compaction/Flink/Garage pipeline operationally unverified | High (carryover) | 5.2, 5.3 (dependency only) |
| G8 | Manifest Kafka topic lacks explicit provisioning | Low | 5.4/5.7 |
| G9 | Provider contract-history limits not modeled at dataset level | High (design constraint) | 5.4 |
| G10 | No dataset discovery/query API | High | 5.6 |
