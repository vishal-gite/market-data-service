# Phase 5 — Dataset Model (PROPOSED)

All entities below are **PROPOSED** additive designs; none are implemented. They extend, and explicitly do not replace, the existing `DatasetManifest` (Phase 4.3, schemaVersion 2) and `historical_coverage_ledger` (Phase 4.2).

## 1. Why a new model is needed (recap of G3/G4/G9)

`DatasetManifest` is scoped to one `(instrumentToken, timeframe, fromTimestamp, toTimestamp)` per backfill job — it answers "did this one ingestion job succeed, and what does coverage look like for this one instrument/timeframe". A research dataset for quantitative use is a different, larger unit: e.g. "every NIFTY weekly option contract traded between two expiries, at 5m and 15m, with quality and coverage status per contract." No existing entity represents that collection, its completeness as a whole, or its provenance back to the individual jobs/manifests that produced its constituent data. A new model is introduced at a layer *above* the existing manifest, composing it rather than duplicating its fields.

## 2. `ResearchDataset` (new, top-level entity)

Identifies a named, versioned, reproducible collection.

| Field | Type | Notes |
|---|---|---|
| `researchDatasetId` | UUID | Deterministic from defining attributes (scope + version), mirroring the existing `DatasetManifest.datasetId` determinism convention. |
| `datasetSchemaVersion` | int | Shape-version of this record, independent of `DatasetManifest.schemaVersion` — never conflated, per the explicit instruction carried over from Phase 4.3. |
| `datasetVersion` | int | Increments only when the *scope* (instrument/contract/timeframe/date-range selection) changes; a re-run that reproduces the identical scope and finds no new data does not bump this. |
| `scopeDescription` | string | Human-readable label, e.g. "NIFTY weekly options, 5m/15m, 2024-01-01..2024-03-31". |
| `instrumentClassScope` | enum/set | `INDEX`, `INDEX_FUTURE`, `STOCK_FUTURE`, `OPTION` (CE/PE), or a combination — reuses `CanonicalInstrument.instrumentClass` values, does not invent new ones. |
| `underlyingScope` | set of underlying symbols | e.g. `{NIFTY, BANKNIFTY}`. |
| `contractSelectionRule` | structured value | How constituent contracts were chosen (explicit list vs. a rule like "all weekly expiries in range" vs. "ATM +/- N strikes per expiry") — must be stored verbatim for reproducibility, never re-derived after the fact. |
| `timeframes` | set of `TimeFrame` | Must be a subset of timeframes actually populated (see `PHASE_5_PROCESSING_ARCHITECTURE.md` for which are populated). |
| `fromDate` / `toDate` | date | Inclusive date-range scope. |
| `canonicalMappingSnapshotRef` | reference | Points at the `provider_instrument_master_snapshots` run(s) (Phase 4.1) active at generation time, or the as-of timestamp used for canonical resolution — needed for reproducibility (closes part of G4). |
| `completenessRollup` | structured value | Aggregated from constituent coverage (see §4) — never independently computed by re-scanning raw data; always derived from the referenced `DatasetManifest`/coverage-ledger rows. |
| `generatedAt` | timestamp | |
| `createdByJobId` | UUID | The Phase 5 *processing* job that assembled this dataset (new concept, distinct from any ingestion `jobId` referenced inside it — see §5). |

## 3. `ResearchDatasetConstituent` (new, join entity)

One row per (instrument/contract, timeframe) that belongs to a `ResearchDataset`.

| Field | Notes |
|---|---|
| `researchDatasetId` | FK to `ResearchDataset`. |
| `canonicalInstrumentId` | FK to existing `CanonicalInstrument` — never a provider token directly. |
| `timeframe` | One `TimeFrame` value. |
| `sourceDatasetManifestIds` | List of existing `DatasetManifest.datasetId` values that contributed data for this constituent — explicit provenance, not inferred at query time. |
| `coverageStatus` | One of `COMPLETE`, `PARTIAL`, `MISSING` — sourced directly from `historical_coverage_ledger`, not recomputed. |
| `availabilityStatus` | **New tri-state, closes G9**: `AVAILABLE`, `MISSING_RECOVERABLE` (a backfill job could still be run to fill this), `UNAVAILABLE_PROVIDER_LIMITATION` (no integrated provider can supply this — e.g., an expired option contract's exact historical strike data is structurally unavailable). This status must be set explicitly by the assembly logic, never defaulted to `AVAILABLE`. |
| `recordCount` | Rolled up from constituent `DatasetManifest.recordCount` values. |

## 4. Completeness rollup semantics (extends, does not reinvent, Phase 4.3's `MissingDataEvaluationStatus`)

A `ResearchDataset`'s overall completeness must distinguish, at the dataset level, the same three states Phase 4.3 established at the manifest level:

1. **Fully evaluated, fully complete** — every constituent's `coverageStatus = COMPLETE` and `availabilityStatus = AVAILABLE`.
2. **Fully evaluated, with known gaps** — some constituents `PARTIAL`/`MISSING` but every constituent's status *was itself successfully evaluated* (not unknown).
3. **Evaluation incomplete/unavailable** — one or more constituents could not be evaluated (coverage lookup failed, or a `DatasetManifest` could not be built) — this must propagate to the dataset-level rollup as "unknown," never silently collapse into state 1 or 2. This is the dataset-level generalization of `MissingDataEvaluationStatus.UNAVAILABLE` and must use the same never-fabricate discipline.

## 5. New "processing job" concept (closes part of G4)

Phase 5 introduces a `DatasetProcessingJob` entity, deliberately distinct from `BackfillJobProgress` (ingestion) and from `DatasetManifest.jobId` (which already refers to a `BackfillJobProgress`):

| Field | Notes |
|---|---|
| `processingJobId` | UUID, own namespace — never reuses or is confused with a `BackfillJobProgress` ID. |
| `processingJobType` | e.g. `TIMEFRAME_DERIVATION`, `RESEARCH_DATASET_ASSEMBLY`, `REPROCESSING` (triggered by a correction). |
| `inputRefs` | Explicit list of inputs consumed: `DatasetManifest` IDs, coverage-ledger keys, or a prior `ResearchDataset` ID (for a re-run/superseding dataset). |
| `outputRefs` | `ResearchDataset` ID(s) or Iceberg table/partition identifiers produced. |
| `processingConfig` | Verbatim configuration used (roll-up rules, contract-selection rule, etc.) — stored, not just referenced by a mutable config name, so historical runs remain reproducible even if defaults change later. |
| `status` / `startedAt` / `completedAt` / `failureReason` | Standard job lifecycle fields, mirroring existing conventions (`BackfillJobProgress`) for consistency. |

## 6. Explicit non-goals of this model

- No pricing, IV, Greeks, volatility, or feature/label fields anywhere in `ResearchDataset`/`ResearchDatasetConstituent` — those remain Service 2/Service 3 concerns and must never be added to this model even as "convenience" fields.
- `ResearchDataset` never stores raw OHLCV rows itself — it is metadata/provenance only; actual row data remains in Postgres (`market_candles_1m` and future per-timeframe tables) and Iceberg. This mirrors `DatasetManifest`'s existing "metadata projection, not a data copy" design.
- No implicit versioning increment on re-evaluation: exactly like `DatasetManifest.schemaVersion` vs. publication-attempt count, `ResearchDataset.datasetVersion` must only increment on a genuine scope change, never on a routine re-check/retry.
