# Phase 4 — Data Model

**Status: PROPOSAL ONLY.** All migrations below are **additive** (new tables or nullable new columns) per master-prompt rule 9 ("Use additive database migrations wherever possible," "Never destroy or overwrite existing historical records"). No existing table is altered destructively; no existing row is modified except where explicitly marked as a safe backfill pattern matching the precedent set by V13.

---

## 1. Proposed new/extended entities

### 1.1 `provider_instrument_master_snapshots` (NEW — Workstream 2)

Addresses the instrument-master point-in-time archival gap identified in `PHASE_4_CURRENT_STATE_ANALYSIS.md` §3.

| Column | Type | Notes |
|---|---|---|
| `id` | UUID PK | generated |
| `provider` | varchar | KITE / DHAN / ANGEL_ONE |
| `snapshot_date` | date | sync run date |
| `provider_instrument_id` | varchar | raw provider token/security ID (string form to accommodate composite Dhan/Angel encodings) |
| `trading_symbol` | varchar | as published |
| `exchange` | varchar | as published |
| `segment` | varchar | as published |
| `instrument_type` | varchar | EQ/FUT/OPT/INDEX as published |
| `expiry_date` | date, nullable | derivatives only |
| `strike_price` | numeric, nullable | options only |
| `option_type` | varchar, nullable | CE/PE |
| `lot_size` | integer, nullable | as published that day |
| `raw_payload` | jsonb, nullable | optional full raw record, per the storage-format decision in Decisions Required |
| `created_at` | timestamptz | insert time |

**Key:** `(provider, snapshot_date, provider_instrument_id)`, append-only, no updates. **This table is forward-looking only** — it begins capturing data from its deployment date forward; it cannot backfill snapshots for dates before Phase 4 is deployed.

**Relationship to existing tables:** Independent of `provider_instrument_mappings` (V11). The mapping table continues to represent "what the system has resolved to a canonical ID"; the new snapshot table represents "what the provider's master contained that day," including tokens never referenced elsewhere. No foreign key is required (these serve different purposes), though `provider_instrument_id` values can be joined informally for reconciliation queries.

### 1.2 `historical_coverage_ledger` extension (OPTIMIZE — Workstream 3)

No new table. Proposed additive changes to the existing V14 table/service:
- Confirm (before implementing) that `timeframe` already varies per row (per the audit finding, the PK includes `timeframe`) — if so, no schema change is needed; the gap is purely that only 1m rows are ever reconciled. The fix is to broaden the existing `HistoricalCoverageGapDetectionScheduler`'s reconciliation query to cover additional timeframes, not a schema change.
- Add a new, optional `source` column (nullable varchar, e.g. `SCHEDULED_RECONCILIATION` / `JOB_COMPLETION`) to distinguish ledger rows written by the existing weekly scheduler from rows written by the new job-completion hook — purely additive, defaults to the existing behavior for old rows (null = legacy reconciliation-only rows).

### 1.3 Dataset manifest schema extension (OPTIMIZE — Workstream 6)

Full field-by-field comparison against the target contract (`docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md`):

| Field | In target contract | In current MVP (`DatasetManifest.java`) | Gap / proposed action |
|---|---|---|---|
| `datasetId` | Yes | Yes | — |
| `datasetVersion` | Yes | Yes (fixed at `1`) | Make it increment per republish; additive behavior change, no schema change |
| `jobId` | Yes | Yes | — |
| `provider` | Yes | Yes | — |
| `sourceLineage` | Yes | **No** | Add nullable field: array of provider request IDs/timestamps, populated from existing chunk-execution records (already exist in `historical_chunk_executions`) |
| `exchange` | Yes | Partial (`exchangeSegment`) | Add distinct `exchange` field; keep `exchangeSegment` for backward compatibility |
| `canonicalInstrumentId` | Yes | Partial (nullable) | Keep; add `instruments[]` array variant for future multi-instrument manifests (additive, optional) |
| `assetClass` | Yes | **No** | Add nullable field, derivable from existing `is_derivative`/instrument-type data |
| `dateRange` | Yes | Partial (`fromTimestamp`/`toTimestamp`) | Keep existing fields; optionally add a nested `dateRange` object for contract parity, additive |
| `tradingSessionsCovered` | Yes | **No** | Add nullable field (list of trading dates covered) — computable from existing chunk-execution rows |
| `interval` | Yes | Partial (`timeframe`) | Keep as-is; naming difference only, document the mapping |
| `datasetCategory` | Yes | **No** | Add nullable enum field (e.g. LIVE_CANDLE / HISTORICAL_CANDLE / FUTURE: DEPTH) |
| `storageLocation` | Yes | **No** | Add nullable field pointing to the Iceberg table/path once Workstream 5/7 archival is confirmed operational |
| `icebergSnapshotId` | Yes | **No** | Add nullable field; populate once `IcebergCompactionJob`/archive job expose snapshot IDs — currently not available since the archive pipeline's operational status is unconfirmed |
| `schemaVersion` | Yes | **No** | Add, reusing the existing `EventMetadata.schemaVersion` convention |
| `instrumentMasterVersion` | Yes | **No** | Add once 1.1's snapshot table exists — reference `snapshot_date`/version used for resolution |
| `recordCount` | Yes | Yes | — |
| `completenessStatus` | Yes | Yes | — |
| `qualitySummary` | Yes | **No** | Add nullable field summarizing data-quality validation results (existing quality/DLQ infrastructure can feed this) |
| `missingDataSummary` | Yes | Partial (chunk counts only) | Expand to target shape (explicit missing-date list), additive |
| `createdAt` | Yes | Partial (`generatedAt`) | Rename mapping documented; `jobCreatedAt` already distinct |
| `commitTimestamp` | Yes | **No** | Add once Iceberg commit visibility exists (depends on archive pipeline being operational) |
| `retryLineage` | Yes | **No** | Explicitly out of scope for Phase 4 MVP per existing code comment ("no multi-version/reprocessing tracking") — flag for Phase 5 |

**Migration approach:** All new manifest fields are additive to the Java record/DTO and, where persisted, additive nullable columns — no existing manifest consumer breaks. The Kafka `DatasetManifestEvent` envelope is versioned via `schemaVersion`, so existing S2/S3 consumers (if any) are unaffected until they opt into the new fields.

### 1.4 Candle → job lineage (NEW — minor, Workstream 6)

Currently `market_candles_1m` (V13) has no way to answer "which job produced this row." Proposed additive column:

| Column | Table | Type | Notes |
|---|---|---|---|
| `source_job_id` | `market_candles_1m` | UUID, nullable | Populated only for historically-backfilled rows going forward (not backfilled onto existing rows — consistent with the "do not fabricate" principle, since old rows have no recorded job association and none should be invented) |

This is intentionally **not backfilled** onto existing rows (unlike V13's canonical-ID backfill, which had a deterministic, verifiable join key). There is no reliable way to retroactively determine which historical job produced an already-persisted candle row where that association wasn't recorded at write time, so fabricating it would violate the "never fabricate identity/lineage" principle.

---

## 2. Live depth/order-book model (Workstream 4 — deferred pending approval, documented for completeness)

If approved, extend the existing `OrderBookDepth` model (`src/main/java/com/marketdata/common/models/OrderBookDepth.java`, currently 5-level bid/ask arrays):

- Add a `levelsSupplied` integer field (so 5-level Kite/Dhan and 20-level Angel One depth can share one model without forcing a fixed array size assumption).
- New Iceberg table `historical.depth_snapshots`, partitioned by `day(capture_time)`, separate from `historical.candles` — distinct schema, distinct write/retention/compaction characteristics.
- No changes to existing tick/candle schemas.

---

## 3. Explicit non-goals for this data model (per master-prompt deferred list)

- No Bronze/raw-payload table is proposed (see Target Architecture §4 rationale).
- No schema change for Dhan reactivation, NSE/BSE direct feeds, or provider failover — out of scope entirely.
- No lot-size effective-dated history table is proposed in this document even though R15 remains open — it was already identified as an open gap pre-Phase-4 and is **not** a Phase 4 workstream per the master prompt's explicit scope (Workstreams 1-7 do not include R15); it is carried in the Risk Register as a cross-phase item, and any schema change for it should be scoped as its own batch, not bundled into Phase 4 instrument-master archival work.
