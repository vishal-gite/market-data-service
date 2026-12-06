# Phase 5 — API Design (PROPOSED)

Covers Batch 5.6 (Research Dataset Query and Access Layer). All content is **PROPOSED**; nothing here is implemented. Reuses the existing `/api/v1/historical` controller architecture and conventions rather than introducing a new microservice (per the master mandate's explicit instruction).

## 1. Design constraints carried over from the existing codebase

- **No new microservice.** `HistoricalController` already lives inside Service 1's single Spring Boot deployable; new endpoints are added to this controller or a closely related sibling controller in the same package, reusing the same security/validation/exception-handling conventions already established (e.g., not-found exceptions for missing jobs, `409` for invalid state transitions).
- **Read-only.** Every new endpoint in this design is a query/discovery endpoint. Dataset *construction* is triggered via existing/extended POST endpoints that create a `DatasetProcessingJob` (see `PHASE_5_PROCESSING_ARCHITECTURE.md`), mirroring the existing `POST /backfill` "fire an async job, poll for status" pattern — never a long-synchronous endpoint that blocks on data processing.
- **Pagination required for any row-level or large-list endpoint**, consistent with the master mandate's explicit requirement; metadata-only endpoints (single dataset lookup) do not need it.

## 2. Proposed endpoint surface

All new paths are proposed under `/api/v1/historical/datasets` (sibling to the existing `/api/v1/historical/jobs` and `/api/v1/historical/coverage` groupings).

| Method & path | Purpose | Notes |
|---|---|---|
| `POST /api/v1/historical/datasets` | Request construction of a new `ResearchDataset` for a given scope (instrument class, underlying, contract-selection rule, timeframes, date range) | Returns `202 Accepted` + a `processingJobId`, mirroring `POST /backfill`'s async-job pattern. Does not block on data availability. |
| `GET /api/v1/historical/datasets/{researchDatasetId}` | Dataset discovery/metadata: scope, version, completeness rollup, generation time | Analogous to `GET /jobs/{jobId}`. |
| `GET /api/v1/historical/datasets/{researchDatasetId}/constituents` | Paginated list of `ResearchDatasetConstituent` rows (instrument, timeframe, coverage/availability status, record count) | Supports filtering by `canonicalInstrumentId`, `timeframe`, `coverageStatus`, `availabilityStatus`; paginated (page/size or cursor, matching whatever convention the rest of the controller already uses — confirm existing pagination convention before implementation, see `PHASE_5_DECISIONS_REQUIRED.md`). |
| `GET /api/v1/historical/datasets/{researchDatasetId}/quality` | Quality/coverage rollup summary only (no row-level constituents) | Lightweight status-check endpoint for S2/S3 polling before consuming row data. |
| `GET /api/v1/historical/datasets?underlying=&instrumentClass=&timeframe=&fromDate=&toDate=` | Dataset search/discovery across existing published datasets | Returns summaries, paginated; supports the "discovery" requirement explicitly called out in the master mandate. |
| `GET /api/v1/historical/datasets/{researchDatasetId}/data` | Bounded row-level OHLCV retrieval for the dataset's constituents (date-range and instrument-filtered) | The only endpoint that touches the Iceberg/Postgres read path directly (closes G1 from the API side); must be strictly bounded/paginated — large exports should be served via a different mechanism (see §4) rather than this endpoint, to avoid unbounded in-memory result sets. |
| `POST /api/v1/historical/datasets/{researchDatasetId}/refresh` | Re-triggers assembly for an existing dataset scope (e.g., after new backfill coverage becomes available) | Idempotent per the processing-architecture rules; does not create a new logical dataset unless scope changed. |

## 3. Response shape principles

- Every dataset-level response includes `datasetSchemaVersion` and `datasetVersion` as distinct fields (never conflated), mirroring the Phase 4.3 discipline around `schemaVersion` vs. publication-attempt vs. event-ID distinctions.
- Completeness/availability must always be representable as `EVALUATED`-with-gaps, `EVALUATED`-clean, or `UNAVAILABLE`/`UNKNOWN` at both the constituent and dataset-rollup level — an API consumer must never be able to confuse "zero gaps found" with "we don't know" from the response shape alone (directly extends the `MissingDataEvaluationStatus` discipline to the dataset API surface).
- Row-level data endpoints return OHLCV(+OI) and identity/provenance fields only (canonical instrument ID, timeframe, bucket times, source manifest/job references) — never any analytic/pricing/feature field, enforcing the Service 2/Service 3 boundary at the API contract level, not just by convention.

## 4. Large-result handling

For genuinely large historical exports (e.g., a full options-chain quarter at 1m), a direct paginated REST endpoint is not an efficient retrieval mechanism. Two non-exclusive options, to be decided in `PHASE_5_DECISIONS_REQUIRED.md`:

- Direct Iceberg table/catalog access info (table name, catalog JDBC URI, partition filter hints) returned by a metadata endpoint, allowing S2/S3 to read Iceberg directly via their own Flink/Spark/Trino/Iceberg-client tooling — avoids Service 1 ever serializing bulk data through its own REST layer.
- An explicit async "export" job (analogous to backfill jobs) that materializes a bounded extract (e.g., to a Garage-hosted Parquet file or a Postgres temp table) and returns a retrieval reference/URL once ready.

**This is listed as an open decision, not a recommendation**, since it depends on how S2/S3 are expected to integrate (pull via their own Iceberg client vs. pull via Service 1's REST API only) — a decision outside Service 1's code and requiring cross-service agreement.

## 5. Authorization and access boundaries

Existing `HistoricalController` endpoints already sit behind whatever authentication/authorization is configured for the rest of the application (not independently re-verified in this analysis pass — out of this document's scope to re-audit general app security). New dataset endpoints should reuse the same mechanism; no new auth scheme is introduced. If dataset endpoints are intended to be called cross-service (by S2/S3 directly, not through a human operator), a service-to-service auth mechanism (API key, mTLS, or existing inter-service mechanism if one already exists elsewhere in the platform) must be confirmed as a prerequisite decision — **UNVERIFIED** whether such a mechanism already exists for S2/S3 to call S1 today; this must be confirmed before Batch 5.6 implementation, not assumed.
