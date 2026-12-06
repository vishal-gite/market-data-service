# Phase 5 — Target Architecture (Final, Corrected)

This supersedes the component decisions in `PHASE_5_TARGET_ARCHITECTURE.md` where they conflict; that document's conceptual flow diagram remains valid context. All decisions below are grounded in `CURRENT_STATE_VALIDATED.md` and `GAP_ANALYSIS_CORRECTED.md`.

## 1. Component decisions (RETAIN / EXTEND / INTRODUCE)

| Component | Decision | Why |
|---|---|---|
| Historical backfill engine | **RETAIN** | Confirmed working: jobs/chunks/checkpoint/retry/resume. No changes. |
| Canonical identity + provider mappings | **RETAIN**, consumed correctly (point-in-time) by new code | Confirmed sound at the mapping level; Phase 5 code must call it with the correct "as of" instant per use case (see §3). |
| Coverage ledger | **RETAIN** | Confirmed working; dataset construction reads from it, does not duplicate it. |
| `DatasetManifest` (computed record) + publication outbox | **RETAIN as-is; do not extend with lineage/versioning fields** | G12: it is intentionally a lightweight, computed snapshot of job/coverage state. Overloading it with dataset lineage would conflate two different lifecycles (job-completion signal vs. research-dataset identity). New entities are introduced instead (§4). |
| `MultiTimeFrameAggregator` (1m→5m/15m, online) | **RETAIN for the live/online path; do not reuse its code for batch re-derivation** | It is correct for streaming use but has no session-close flush and cannot be invoked outside the live tick path. A new, Flink-based **batch derivation job** re-implements the same OHLCV/OI aggregation rule against archived Iceberg 1m data, with parity tests against this class (see `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §3). |
| Iceberg `historical.candles` table (append-only, day-partitioned) | **EXTEND (partition evolution), do not replace** | Add an instrument-grouping partition field (see §5) via Iceberg partition evolution (metadata-only; does not rewrite existing data files). Keep single logical table; do not split into per-timeframe tables (decision D2, resolved below). |
| `IcebergCompactionJob` | **EXTEND** | Add `ExpireSnapshots` and `RewriteManifests` stages to the existing maintenance pipeline (G6). Same job, same module, additive stages only. |
| Flink streaming archive job (`DataLakeArchiveJob`) | **RETAIN unchanged** | Append-only write is still correct for first-write archival; corrections are handled by a *separate* new path (§3), not by modifying this job's semantics. |
| Auth (`ServiceApiTokenFilter`) | **RETAIN for Phase 5.1-5.5; EXTEND only if Phase 5.6 external exposure requires scoping** | G13: adequate floor for same-trust-boundary internal calls. Scoped tokens are optional future work, not a Phase 5 blocker. |
| New: Research dataset derivation job (Flink, bounded) | **INTRODUCE** | Required for G2/G7; reads Iceberg via Flink's `IcebergSource` batch mode, writes multi-timeframe + corrected data back to Iceberg. First genuinely new Flink job in the system. |
| New: Correction reconciliation consumer | **INTRODUCE** | Consumes `marketdata.candles.corrected`, maintains a stale-partition ledger (new table), does not touch Iceberg directly (reprocessing is done by the batch job, not inline). |
| New: Research dataset read API | **INTRODUCE** | Thin, bounded, read-only REST layer in the existing Spring app; delegates bulk reads to bounded Iceberg scans or pre-generated Parquet exports in Garage, never raw catalog/credential exposure (§6). |

## 2. Why no new infrastructure (reaffirmed)

ClickHouse/Spark/Trino/MinIO/Rust/new DB/new broker: still not justified. The gaps found in this pass (G2, G5, G7, G12) are all **modeling and completeness gaps in the existing stack**, not throughput or engine-capability gaps. Introducing a new query engine (e.g. Trino over Iceberg) is explicitly deferred to a future phase and only if bounded Iceberg scans from the Spring app (§6) prove insufficient under real load — this must be evidence from runtime benchmarking, not assumed up front.

## 3. Canonical identity resolution — single rule for Phase 5 code

Because G11 confirms two existing call sites disagree, **all new Phase 5 code must resolve canonical identity as of the data's own timestamp** (the `HistoricalArchiveEventPublisher` convention — "as of `bucketStartTime`"/"as of the source record's own event time"), never "as of now." This applies to:
- The dataset derivation job resolving identity for each candle it reads from Iceberg.
- Any new persisted dataset-constituent row that denormalizes a canonical instrument ID.

`DatasetManifestService`'s existing "as of now" behavior is **left unchanged** (it is a job-completion/coverage signal, not a data-identity record) — this is a known, documented divergence between two different concerns, not something Phase 5 is chartered to fix (fixing it would be a refactor of completed Phase 4 work, which is out of scope).

## 4. New persisted entities (summary; full DDL in `DATABASE_AND_KAFKA_CONTRACTS.md`)

- `research_datasets` — one row per **dataset scope** (instrument/segment/timeframe-set/date-range definition), independent of any single generation run.
- `research_dataset_revisions` — one row per **generation attempt that produced a new data revision** of that scope (immutable once published; see `DATASET_VERSIONING_AND_LINEAGE.md`).
- `research_dataset_constituents` — one row per (revision, source manifest/job) contribution, carrying the `AVAILABLE / MISSING_RECOVERABLE / UNAVAILABLE_PROVIDER_LIMITATION / UNKNOWN` status per constituent (G… from gap analysis; never fabricate).
- `dataset_processing_jobs` — one row per Flink/batch execution (derivation, reconciliation), independent of `research_dataset_revisions` row state until it completes (processing failure must not corrupt ingestion-job status — see `FLINK_EXECUTION_AND_RECOVERY.md`).
- `stale_candle_partitions` — new table recording which Iceberg logical partitions (instrument+date+timeframe) are stale due to a correction, keyed by a **stable identity** (instrument_token, trading_date, timeframe), not by `marked_stale_at` timestamp (see `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §2 for why timestamp-as-identity is wrong).

None of these replace or alter `historical_backfill_jobs`, `historical_coverage_ledger`, or `dataset_manifest_publications`. They are additive and reference the existing tables by ID only.

## 5. Iceberg partition strategy — Decision D2 resolved

**Decision: keep a single `historical.candles` table; add `instrument_token` (or `canonical_instrument_id`) as a partition field via Iceberg partition evolution, in addition to the existing day transform on `bucket_start_time`.**

Rationale:
- Per-timeframe tables would require the derivation job to fan out writes across N tables and complicate compaction/retention policy per table for no query benefit, since `timeframe` is a low-cardinality column suitable for a **non-partition** filter predicate (Iceberg's column statistics/min-max pruning handles this acceptably once instrument partitioning exists).
- Instrument-token partitioning directly fixes G7 (today's single worst query-performance gap) because most consumer queries (S2/S3, dataset APIs) filter by instrument first.
- Partition evolution is metadata-only in Iceberg — it does not require rewriting existing data files, only affects files written after the change, which is compatible with the "no destructive migration" constraint. Existing (pre-evolution) files remain correctly queryable; compaction will naturally rewrite them into the new spec over time.

Marked: **DECIDED** (technical decision, within engineering authority — does not require business/product-owner approval per the decision register's distinction in §3 of `D1_D9_DECISION_REGISTER.md`).

## 6. Data access layering — Decision D1/D3 resolved

Four distinct access patterns, each with a distinct mechanism — do not collapse them:

| Access pattern | Mechanism | Why |
|---|---|---|
| Dataset metadata/discovery (which datasets exist, coverage, quality status) | Spring REST reading from the new Postgres tables (§4) | Small, structured, low-latency; no Iceberg access needed at all. |
| Bounded OHLCV/OI queries (e.g. "give me 1 month of 15m candles for one instrument") | **Direct bounded Iceberg read from the Spring app**, using the Iceberg Java API / `TableScan` with partition+column pruning, executed synchronously with a hard row-count/time-range cap | Confirmed feasible: the app already has the Iceberg catalog JDBC connection details available at the infrastructure level (same Postgres instance); this is a **new, narrowly-scoped read-only code path**, not exposing the catalog itself. |
| Large dataset exports (e.g. "give me 2 years of options chain data for model training") | **Asynchronous Garage Parquet export**, produced by the new derivation/export job, with S2/S3 retrieving a presigned/service-token-gated download URL, never direct Garage credentials | Matches existing async job patterns (backfill engine) and avoids unbounded synchronous REST responses. |
| Catalog/credentials themselves | **Never exposed** | No endpoint returns Iceberg catalog JDBC connection strings, Garage access keys, or raw storage paths. All of the above goes through the Spring app's own service account. |

Marked: **DECIDED** for the layering principle; **D3's exact export file format/retention window remains REQUIRES OWNER APPROVAL** (business decision: how long are exports retained, what format variants are needed) — see decision register.

## 7. Service boundary restatement (unchanged, re-affirmed after this pass)

- **Service 1** stops at: normalized/quality-scored market data, candles (all timeframes it owns), coverage, manifests, and now research-dataset construction/access as scoped above.
- **Service 2** owns: pricing, IV, Greeks, volatility, regime, risk. Phase 5 introduces **no** pricing/IV/Greeks logic into S1 — the new derivation job performs only OHLCV/OI timeframe roll-up and correction reconciliation, nothing else.
- **Service 3** owns: features, labels, ML datasets. Phase 5's "research dataset" is raw/normalized market data organized for consumption, not a feature set — S3 remains responsible for turning it into features.

No boundary changes are proposed in this pass.
