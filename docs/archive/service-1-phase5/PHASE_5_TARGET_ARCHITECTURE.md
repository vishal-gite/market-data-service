# Phase 5 — Target Architecture (PROPOSED)

Everything in this document is **PROPOSED**, pending approval per the master mandate. Nothing here has been implemented. It is organized around closing the gaps in `PHASE_5_GAP_ANALYSIS.md` while strictly reusing the components inventoried in `PHASE_5_CURRENT_STATE_ANALYSIS.md`.

## 1. Guiding principles (carried over from the master mandate, restated for this phase)

1. Reuse the existing historical backfill engine, canonical identity, coverage ledger, and dataset manifest/outbox — Phase 5 adds *new consumers and a new higher-level dataset layer*, not a parallel ingestion or identity system.
2. Reuse the existing Flink/Iceberg/Garage pipeline for storage; extend it with a read path and the missing maintenance operations, rather than replacing it.
3. Never fabricate data: unavailable timeframe data, unavailable coverage, and unavailable provider contract history must all be explicitly represented as "unknown/unavailable", never silently omitted or backfilled with derived approximations labeled as real data.
4. Keep Service 2/Service 3 responsibilities (pricing, IV, Greeks, features, labels) entirely out of Service 1. Phase 5 produces normalized, quality-scored, lineage-tracked market-data datasets — nothing resembling an indicator or analytic value.
5. Every new piece of infrastructure must be justified against gaps in `PHASE_5_GAP_ANALYSIS.md`; no technology is added for its own sake (see §6 of this document for the explicit technology evaluation).

## 2. Component-by-component decision table

| Existing component | Decision | Rationale |
|---|---|---|
| `BackfillTaskCoordinator`/`BackfillWorker`/`HistoricalBackfillRepository` | **RETAIN** | Fully reused as the sole ingestion mechanism; Phase 5 never re-implements chunking/checkpointing/retry. |
| Canonical identity (`CanonicalInstrument`, `ProviderInstrumentMapping`) | **RETAIN** | Already supports point-in-time resolution; Phase 5 dataset construction must call it the same way `HistoricalArchiveEventPublisher` does (as-of candle time), not the "as of now" shortcut used by the manifest builder. |
| `HistoricalCoverageGapDetectionService` / coverage ledger | **RETAIN, EXTEND (additive)** | Authoritative per-instrument/timeframe coverage signal; Batch 5.4/5.5 consume it as-is. Extension: coverage ledger must be populated for every new timeframe introduced in Batch 5.5 (additive rows, same schema, new `timeframe` key values — no schema change required). |
| `DatasetManifest` / `DatasetManifestService` / publication outbox | **RETAIN, do not duplicate; reference from a new higher-level entity** | Still the correct unit for "one backfill job's outcome." A new `ResearchDataset`/`ResearchDatasetManifest` concept (Batch 5.4) references a set of per-job `DatasetManifest`s as its provenance inputs; it does not replace or restructure the existing manifest. |
| `DataLakeArchiveJob` (Flink, Kafka->Iceberg) | **RETAIN, EXTEND (new job for read-side, not modifying this one)** | Working streaming write path with exactly-once checkpointing; left untouched. A new, separate Flink *or* direct-JDBC-catalog read mechanism is introduced for query/dataset-materialization (Batch 5.2/5.6) — see §4. |
| `IcebergCompactionJob` | **EXTEND (additive)** | Add `expireSnapshots`/orphan-file cleanup alongside the existing `RewriteDataFiles` operation (Batch 5.3) — closes G6. Scheduling/operational verification remains a Phase 4.4 dependency (G7), not re-implemented here. |
| Iceberg `historical.candles` table | **RETAIN, do not restructure; introduce new sibling tables for new timeframes** | Per-timeframe partitioned tables (`historical.candles_5m`, `historical.candles_15m`, ... or a single table with `candle_interval` added to the partition spec) are evaluated in Batch 5.3; existing table/schema is not destructively changed. |
| Multi-timeframe aggregation (`MultiTimeFrameAggregator`) | **EXTEND for live path; INTRODUCE NEW COMPONENT for historical/batch derivation** | The live aggregator already proves the roll-up logic (OHLC/volume/OI combination rules) for 5m/15m; Batch 5.5 introduces a *batch/historical* timeframe-derivation capability that reuses the same roll-up semantics against persisted 1m data (both OLTP and Iceberg), covering 3m/10m/30m/1h/1d, run as an idempotent, replayable job — not a live-streaming aggregator. |
| `CandleCorrectionEngine` + correction Kafka topic | **RETAIN, INTRODUCE NEW CONSUMER** | A new, additive correction-reconciliation consumer (Batch 5.1/5.5) listens to `marketdata.candles.corrected` and marks affected historical-dataset partitions as needing reprocessing — closes G5 — without changing the correction engine itself. |
| `HistoricalController` | **EXTEND (additive endpoints)** | New read-only dataset-discovery/query endpoints are added under the existing `/api/v1/historical` controller or a sibling controller in the same package — reusing existing auth/validation conventions, not a new microservice (closes G1/G10). |
| Kafka topic set | **EXTEND (additive)** | New topics only where justified (e.g., an explicit `dataset-manifest` provisioning entry — G8; a `candle-reprocessing-request` topic if Batch 5.1 needs one — see roadmap). No existing topic is renamed or repurposed. |

## 3. Target architecture overview (conceptual flow)

```
[Live ticks] -> [1m candle aggregation] -> [market_candles_1m, canonical_instrument_id]
                                                  |
                                                  +-> [HistoricalArchiveEventPublisher] -> Kafka(historical.archive) -> [DataLakeArchiveJob] -> Iceberg(historical.candles, 1m)
                                                  |
[Historical backfill engine] --(same upsert path)-+

[NEW] Batch historical timeframe derivation job(s)
   reads 1m from Postgres AND/OR Iceberg (design decision in 5.5)
   -> derives 3m/10m/30m/1h/1d using MultiTimeFrameAggregator-equivalent roll-up rules
   -> writes to new Iceberg sibling table(s)/partitions
   -> updates coverage ledger for the new timeframe rows

[NEW] Correction-reconciliation consumer
   subscribes to marketdata.candles.corrected
   -> marks affected (instrument, date, timeframe) partitions "needs reprocessing"
   -> (manual or scheduled) triggers re-derivation / re-archival for that partition only

[NEW] Research Dataset Engineering layer (Batch 5.4)
   assembles a ResearchDatasetManifest from:
     - one or more per-job DatasetManifests (existing, referenced not duplicated)
     - coverage ledger rows across the requested instrument/contract/timeframe/date set
     - canonical identity resolution for every instrument in scope
   -> persists ResearchDatasetManifest (new, additive table)
   -> publishes a dataset-ready event (reuses the existing outbox/reliable-publish pattern)

[NEW] Research Dataset Query/Access layer (Batch 5.6)
   new read-only endpoints on HistoricalController (or sibling controller)
   -> dataset discovery, metadata, coverage/quality status
   -> delegates actual row-level data retrieval to the Iceberg read path (new capability, 5.2/5.6)

[Service 2 / Service 3] <- consume dataset-ready Kafka events + call the new query API
```

## 4. Flink/read-path decision (central Batch 5.2 design question)

Two realistic options exist for closing G1 (no read path); both reuse the existing JDBC-catalog Iceberg table, neither requires introducing a new processing engine:

- **Option A — Direct JDBC-catalog Iceberg reads from the Spring Boot app** (no new Flink job): the main application adds an Iceberg Java API dependency (table/catalog read, not a new Flink runtime) and reads the `historical.candles` table directly for dataset-materialization and query-serving purposes. Simpler operationally (no new Flink deployable), but couples the Spring Boot app to Iceberg library versions already used by `flink-datalake`.
- **Option B — A new, separate bounded Flink batch job** that reads Iceberg and writes materialized research-dataset output (e.g., back into Postgres, or into new Iceberg tables) on demand or on a schedule, keeping the Spring Boot app fully decoupled from Iceberg internals.

**Recommendation (requires explicit approval, not yet decided):** start with **Option A** for the query/discovery API (Batch 5.6) — it is the smaller change and the query API's role is metadata/coverage/status lookups that are mostly already satisfied by Postgres (coverage ledger, manifests); only bulk row-level retrieval needs Iceberg reads, and those are naturally request-scoped, not continuous-streaming, workloads. Reserve **Option B** for Batch 5.5's historical timeframe derivation, where Flink's existing batch/bounded-execution capability (already proven by the archive job's bounded-source integration test) is a more natural fit for large-scale re-derivation over historical ranges.

This decision must be confirmed in `PHASE_5_DECISIONS_REQUIRED.md` before implementation begins.

## 5. Dataset model shape (summary; full detail in `PHASE_5_DATASET_MODEL.md`)

A new `ResearchDataset` concept is introduced at a level above the per-job `DatasetManifest`:

- Identifies a logical collection by instrument-class scope (e.g., "NIFTY index + weekly option chain"), date range, timeframe set, and a dataset schema/version.
- References (by ID, not by copy) every contributing `DatasetManifest` and coverage-ledger row.
- Carries its own completeness/quality rollup, computed from (not duplicating) the referenced manifests' `completenessStatus`/`missingDataEvaluationStatus`.
- Explicitly represents provider-limitation gaps (G9) as a distinct status from both "complete" and "genuinely missing" — e.g., a tri-state per contract: `AVAILABLE`, `MISSING_RECOVERABLE` (can be backfilled), `UNAVAILABLE_PROVIDER_LIMITATION` (cannot be recovered from any integrated provider, must not be fabricated).

## 6. Technology evaluation (existing stack only; no new infra without justification)

| Technology | Current role | Phase 5 requirement | Verdict |
|---|---|---|---|
| TimescaleDB/PostgreSQL | OLTP system of record; also the Iceberg JDBC catalog backing store | Needs new additive tables (`ResearchDataset`, reprocessing-queue, timeframe coverage rows) and possibly a materialized "read-optimized" projection for frequently-queried dataset metadata | **Sufficient — RETAIN**, no new database needed |
| Kafka | Event transport for archive, corrections, manifests | Needs 1-2 additive topics (dataset-ready events, optionally a reprocessing-request topic); existing single-broker Compose setup is adequate for current declared scale, production replication factor is a separate operational concern (already RF=1 everywhere, a pre-existing condition, not introduced by Phase 5) | **Sufficient — RETAIN** |
| Redis | Live quote cache, trace-ID allocation | No Phase 5 requirement identified beyond possibly caching frequently-requested dataset metadata (optional optimization, not required) | **Sufficient — RETAIN**, optional use |
| Flink | Streaming archive ingestion (`DataLakeArchiveJob`), compaction maintenance job | Needs a new batch job for timeframe derivation (Option B, §4) and possibly a scheduled trigger for `IcebergCompactionJob` (currently externally/manually triggered) | **Sufficient — RETAIN, EXTEND** |
| Parquet | Iceberg's on-disk format | No change | **Sufficient — RETAIN** |
| Iceberg | Columnar archive table, JDBC catalog | Needs new sibling tables/partition strategy for additional timeframes (Batch 5.3/5.5), snapshot-expiry maintenance (G6), and a read API (G1) | **Sufficient — RETAIN, EXTEND** |
| Garage (S3-compatible) | Iceberg warehouse backing store | No change; same bucket, same credentials model | **Sufficient — RETAIN** |

**Explicitly not introduced, with justification:**
- **ClickHouse/Trino:** the query workloads identified (dataset discovery/metadata, coverage status, bounded row-range retrieval scoped to a dataset request) do not establish a demonstrated need for a dedicated OLAP query engine; Iceberg's native Java read API plus existing Postgres metadata tables are sufficient for the scoped query patterns. Revisit only if Batch 5.6 benchmarks show unacceptable query latency against the Iceberg-direct approach.
- **Apache Spark:** Flink already performs the equivalent role (batch + streaming on one engine) and is already operational for archive ingestion; introducing a second processing engine for timeframe derivation would duplicate operational surface area without a demonstrated capability gap Flink cannot fill.
- **MinIO:** Garage already fills the S3-compatible object-storage role; no capability gap identified.
- **Rust:** no low-latency, allocation-sensitive hot path was identified in the Phase 5 scope (this is a batch/analytical dataset-engineering phase, not a tick-processing latency phase); JVM-based implementation (consistent with the rest of Service 1) is sufficient.
- **A new message broker / new database:** no gap analysis entry justifies either.

## 7. Boundary enforcement

Nothing in this target architecture computes pricing, IV, Greeks, volatility analytics, technical indicators, or ML features. The `ResearchDataset` concept stops at normalized, quality-scored, lineage-tracked OHLCV(+OI) data per instrument/contract/timeframe. All analytics remain Service 2/Service 3 responsibilities, consumed via the existing Kafka contracts and the new read-only query API — never computed inside Service 1.
