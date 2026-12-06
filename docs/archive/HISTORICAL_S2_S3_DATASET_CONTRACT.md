# Historical Dataset Contract — S1 → S2/S3 (Gap 5: Dataset Manifest & Readiness Events)

**Status: PROPOSED / RECOMMENDED DESIGN.** Nothing described in this document exists
in source today. This was verified by searching `src/main/java` for `DatasetReady`,
`JobCompleted`, `JobFailed`, and "dataset manifest" — **no matches found**. The only
related, already-IMPLEMENTED pieces in S1 are the historical-ingestion job/chunk
tracking and reconciliation reporting described in `S1_PHASE_6_HISTORICAL_INGESTION.md`
(`BackfillAuditRecord`, `HistoricalDataService.getReconciliation`,
`GET /jobs/{jobId}/reconciliation`) and the Iceberg data-lake layer described in
`S1_PHASE_7_DATA_LAKE.md` (`historical.candles` Iceberg table, daily partition on
`bucket_start_time`, `schema_version` and `canonical_instrument_id` fields present on
every archived record). This document proposes a **dataset manifest and event
contract that sits on top of those existing, verified building blocks** — it does not
replace or duplicate them, and it deliberately reuses their field names and
vocabulary rather than inventing new ones.

There is no `docs/HISTORICAL_ARCHITECTURE_DECISIONS.md` in this repository at the time
of writing (checked — file does not exist), so the canonical instrument-identity
cross-reference instead uses the field names already confirmed in
`S1_DATA_DICTIONARY.md` and `S1_PHASE_7_DATA_LAKE.md`: live/historical records carry
`instrumentToken` (broker/Kite-specific) today, and the Iceberg-archived record
additionally carries `canonical_instrument_id` (the canonical, cross-broker identity
referenced by the mandate's Part 3-C, produced by `InstrumentMasterService`).
`S1_DATA_DICTIONARY.md` explicitly notes there is **no** separate
`canonicalInstrumentId` field on the live tick/candle record today — only on the
Iceberg-archived historical record. The dataset manifest proposed below therefore
uses `canonicalInstrumentId` as the primary instrument identity field, consistent with
what the data lake already persists, and never relies on `instrumentToken` alone for
cross-service identity.

## 0. Scope and relationship to S2/S3

- **S1 (this repository)** owns live and historical market-data acquisition,
  validation, and archival (Kafka live topics; TimescaleDB `historical_candles`;
  Iceberg `historical.candles` table via the `flink-datalake` module).
- **S2 (Market Analytics Service, separate repo)** consumes historical datasets to
  compute pricing, IV, Greeks, options/futures/volatility/liquidity analytics.
- **S3 (Feature Engineering Service, separate repo)** consumes historical datasets
  (including S2's derived analytics) to build its feature catalogue, computed
  features, datasets, labels, and feature-serving layer.
- This document defines **only the interface boundary**: what S1 publishes to
  describe and announce historical datasets, so S2/S3 can discover, validate
  completeness of, and safely consume what S1 has produced. It does **not** define
  anything about S2/S3 internals (that is out of scope and belongs in their own
  repos); the 29-page options-engine specification was consulted only to determine
  which granular historical data elements the manifest must be able to describe (see
  §5).

## 1. Dataset Manifest Schema (PROPOSED)

A **dataset manifest** is a single, immutable (per version) metadata record that
describes one logically complete historical dataset produced by an S1 backfill /
archival job, keyed to the existing job/chunk/reconciliation model already
implemented in `historical/*`. One backfill job (`HistoricalBackfillJob` /
`BackfillAuditRecord.jobId`) produces one manifest per `(datasetId, datasetVersion)`.

| Field | Type | Notes |
|---|---|---|
| `datasetId` | `string` (UUID or deterministic slug) | Stable identity of the logical dataset (e.g. one instrument/date-range/interval combination), distinct from `datasetVersion`. |
| `datasetVersion` | `integer` (monotonic, per `datasetId`) | Incremented on every reprocessing/correction of the same logical dataset; never mutated in place. |
| `jobId` | `UUID` | **Reused as-is** from the existing `HistoricalBackfillJob` / `BackfillAuditRecord.jobId` — the manifest is a downstream projection of the job, not a parallel identifier space. |
| `provider` | `string` enum (`KITE`, `DHAN`, …) | Source lineage — matches `marketdata.provider.historical-selection` values already used in `historical/client/*`. |
| `sourceLineage` | `object` | `{ "provider": "KITE", "providerRequestIds": [...], "retrievedAt": "<ISO-8601>" }` — traceability back to the exact upstream API calls, for audit and dispute resolution. |
| `exchange` | `string` (`NSE`, `BSE`, `NSE_FNO`, …) | Matches existing `TradingDayCalculator` segment vocabulary (`NSE_FNO`, `NSE_EQUITY`). |
| `canonicalInstrumentId` | `string` | **Reuses** the `canonical_instrument_id` field already present on the Iceberg-archived record (Phase 7, §8 acceptance criterion 9). For multi-instrument datasets, this field is omitted at the manifest level and an `instruments[]` array of `canonicalInstrumentId` is used instead (see §1.1). |
| `assetClass` | `string` enum (`EQUITY`, `FUTURES`, `OPTIONS`, `INDEX`) | |
| `dateRange` | `object` | `{ "from": "<ISO-8601 date>", "to": "<ISO-8601 date>" }` — inclusive. |
| `tradingSessionsCovered` | `integer` | Count of actual trading sessions in range per `TradingDayCalculator`, distinct from calendar-day span — lets consumers detect silent gaps without re-deriving the trading calendar themselves. |
| `interval` | `string` (`1m`, `5m`, `1d`, `tick`, …) | |
| `datasetCategory` | `string` enum (`CANDLE`, `TICK`, `OPEN_INTEREST`, `FUTURES_BASIS`, `OPTION_CHAIN_SNAPSHOT`, …) | See §5 for why this list is broader than plain candles. |
| `storageLocation` | `object` | `{ "type": "ICEBERG"\|"TIMESCALEDB", "table": "historical.candles", "path": "warehouse/historical/candles/..." }` — reuses the existing `historical.candles` Iceberg table name and TimescaleDB `historical_candles` table name verbatim; never a new ad hoc location string. |
| `icebergSnapshotId` | `string` (nullable) | Present only when `storageLocation.type == "ICEBERG"`; the exact committed Iceberg snapshot ID (as already surfaced in Phase 7's live-acceptance run, e.g. `8384857962523279351`), giving consumers a reproducible, time-travel-queryable read. |
| `schemaVersion` | `string` | **Reuses** the existing `schema_version` field already written to every Iceberg record (Phase 7). Manifest-level `schemaVersion` must equal the `schema_version` of every record in the dataset — a mismatch is a manifest validation failure, not a partial-success case. |
| `instrumentMasterVersion` | `string`/`integer` | Version of `InstrumentMasterService`'s instrument master data as of dataset production, so consumers can detect stale/renamed instrument mappings between dataset versions. |
| `recordCount` | `integer` | Total records (candles/ticks/rows) in the dataset. |
| `completenessStatus` | `string` enum (`COMPLETE`, `PARTIAL`, `FAILED`) | Derived from the existing reconciliation model: `COMPLETE` iff `chunksFailed == 0 && chunksPending == 0`; `PARTIAL` iff `chunksSucceeded > 0` and (`chunksFailed > 0` or `chunksPending > 0`); `FAILED` iff `chunksSucceeded == 0`. |
| `qualitySummary` | `object` | `{ "ohlcValidationFailures": 0, "duplicatesResolved": 0, "unexplainedGaps": 0 }` — sourced from existing `BackfillWorker` validation/gap-detection counters, not newly computed. |
| `missingDataSummary` | `array` | List of `{ "from": ..., "to": ..., "reason": "PROVIDER_GAP"\|"CANCELLED"\|"RATE_LIMITED"\|... }`, derived directly from `BackfillAuditRecord.rejectedChunks`. |
| `createdAt` | `ISO-8601 timestamp` | When the manifest itself was generated (not when the job started). |
| `commitTimestamp` | `ISO-8601 timestamp` | When the underlying storage write was durably committed (Iceberg snapshot commit time, or TimescaleDB transaction commit time). Distinct from `createdAt` because manifest generation may lag the storage commit. |
| `retryLineage` | `array` | Ordered list of `{ "attemptJobId": ..., "datasetVersion": ..., "outcome": "SUPERSEDED"\|"FAILED", "reason": ... }` — full reprocessing history for this `datasetId`, so a consumer that cached an older `datasetVersion` can see exactly why/when it was superseded. |

### 1.1 Multi-instrument datasets

For datasets spanning many instruments (e.g. a full NIFTY options chain backfill),
`canonicalInstrumentId` at the top level is replaced by:

```jsonc
"instruments": [
  { "canonicalInstrumentId": "NSE_FNO:NIFTY:OPT:2025-06-26:25000:CE", "recordCount": 7488 },
  { "canonicalInstrumentId": "NSE_FNO:NIFTY:OPT:2025-06-26:25000:PE", "recordCount": 7491 }
]
```
with `recordCount` at the manifest root remaining the sum across all instruments.

## 2. Event Definitions (PROPOSED)

All events share a common envelope: `eventId` (UUID), `eventType`, `datasetId`,
`datasetVersion`, `jobId`, `emittedAt`, and a `manifest` payload (full manifest for
terminal events; `null`/partial for in-progress events).

### 2.1 `dataset-ready`
Emitted exactly once per `(datasetId, datasetVersion)` when `completenessStatus`
transitions to `COMPLETE`. Carries the full manifest (§1). This is the signal S2/S3
use to begin consuming a dataset with confidence that no further records will be
appended under this version.

### 2.2 `job-completed`
Emitted when the underlying backfill job (`HistoricalBackfillJob`) reaches a terminal
successful state (mirrors the existing `BackfillJobState` terminal transitions, not a
new state machine). A `job-completed` event may correspond to a `COMPLETE` **or**
`PARTIAL` `completenessStatus` — completion of the job is not the same claim as
completeness of the data (see §2.4). Always carries `jobId`, `completenessStatus`,
and a link to the manifest.

### 2.3 `job-failed`
Emitted when a job reaches `BackfillJobState.FAILED` (or is `CANCELLED` with zero
chunks succeeded). Carries `jobId`, `failureReason`, and the partial
`BackfillAuditRecord` snapshot at time of failure (`chunksSucceeded`,
`chunksFailed`, `rejectedChunks`) so consumers can decide whether any already-visible
partial data is usable, rather than guessing from job state alone.

### 2.4 Partial-completion behavior
A job can finish (`job-completed`) with `completenessStatus = PARTIAL` when some
chunks failed/cancelled but others succeeded (reusing the existing
`chunksSucceeded`/`chunksFailed`/`chunksPending` reconciliation fields verbatim — see
`S1_PHASE_6_HISTORICAL_INGESTION.md` §3.2). In this case:
- **No `dataset-ready` event is emitted** for that `datasetVersion` — `dataset-ready`
  is reserved for `COMPLETE` only, so S2/S3 never need to special-case partial data
  arriving as "ready."
- A `job-completed` event with `completenessStatus = PARTIAL` **is** emitted, so
  consumers that explicitly want best-effort/partial data (e.g. for low-latency
  approximate features) may opt in, but the default/safe consumption path is to wait
  for `dataset-ready`.
- When the job is later resumed/reprocessed and reaches `COMPLETE`, a new
  `datasetVersion` is published with a fresh `dataset-ready` event and a
  `retryLineage` entry pointing back at the superseded partial attempt.

### 2.5 Idempotency approach
- Every event carries a globally unique `eventId`; consumers MUST de-duplicate on
  `eventId`, not on `(datasetId, datasetVersion)` alone, because retried publishes
  (e.g. after a Kafka producer retry) reuse the same `eventId` for the same logical
  emission.
- `(datasetId, datasetVersion)` is itself idempotent at the storage layer: manifests
  are immutable once published; re-publishing the same `(datasetId, datasetVersion)`
  manifest (e.g. after a producer crash/restart) MUST be byte-identical or rejected
  by schema/consistency validation — never silently overwritten with different
  content under the same version.
- This mirrors the existing upsert/precedence pattern already implemented in
  `JdbcHistoricalBackfillRepository` (LIVE-vs-HISTORICAL precedence) rather than
  introducing a new idempotency mechanism.

### 2.6 Consumer acknowledgement
- Standard Kafka consumer-group offset commit is the acknowledgement mechanism — no
  separate ack/callback API is introduced. S2/S3 commit offsets only after the
  dataset has been durably registered in their own ingestion bookkeeping, per normal
  at-least-once consumer semantics.
- For workflows that need confirmation of downstream consumption for audit purposes
  (e.g. "did S2 ingest manifest version 4 before it was superseded by version 5"),
  this is a **consumer-side** concern (S2/S3 own repos), not something this topic's
  contract mandates; S1 only guarantees it will not delete/expire a manifest's
  backing storage while retention policy (§3) allows access.

### 2.7 Replay / reprocessing semantics
- Replaying a `dataset-ready` event (e.g. S2/S3 resetting consumer offsets to
  reprocess history) is always safe: manifests are immutable per version, so
  re-reading an old `datasetVersion`'s event yields the same manifest content and the
  same underlying Iceberg snapshot/TimescaleDB rows (Iceberg snapshot IDs are
  immutable and time-travel-queryable by design — reused from Phase 7, not
  reinvented).
- Reprocessing a dataset (new backfill attempt against the same `datasetId`, e.g.
  after a provider-side data correction) always produces a **new**
  `datasetVersion`, never mutates a previously published one. The `retryLineage`
  field (§1) lets a consumer walk from the new version back to every prior attempt.
- Consumers that cache "latest known version" per `datasetId` should treat a new
  `dataset-ready` for the same `datasetId` as a correction notice (new
  `icebergSnapshotId`), not an incremental append, unless the manifest's `dateRange`
  is additive (append-only daily backfill) and non-overlapping with the prior
  version — the manifest MUST make this explicit via a `versionRelation` field:
  `APPEND` | `CORRECTION` | `SUPERSEDE`.

### 2.8 Version compatibility rules
- `schemaVersion` on the manifest (reusing the existing per-record `schema_version`)
  follows semantic versioning: a `MAJOR` bump indicates a breaking field
  removal/type-change that requires consumer code changes; `MINOR` indicates
  additive, backward-compatible new fields; consumers MUST ignore unknown fields
  (forward-compatible parsing) rather than failing closed.
- S1 guarantees at least N-1 `schemaVersion` MAJOR support for already-published
  historical manifests (old data is never silently rewritten to a new schema without
  a new `datasetVersion`); a `MAJOR` schema change going forward only affects newly
  produced datasets, never retroactively mutates archived ones.
- The event envelope itself (`eventId`/`eventType`/`datasetId`/`datasetVersion`/
  `jobId`/`emittedAt`) is versioned independently via a top-level
  `envelopeVersion` and is expected to change far less frequently than
  `schemaVersion`.

## 3. Separate Kafka Topics — Not Shared With Live Market-Data Events

Dataset lifecycle events (manifest/readiness/job-completion) are published on
**dedicated historical-dataset topics**, structurally and operationally separate
from the live tick/candle topics already defined in S1's Kafka reliability layer
(`S1_PHASE_3_KAFKA_RELIABILITY.md`) and from the `marketdata.historical.archive`
topic introduced in Phase 7 (which carries per-record archive payloads, not
dataset-level lifecycle events).

**Proposed topics:**

| Topic | Purpose | Partitions (proposed) | Retention (proposed) |
|---|---|---|---|
| `historical.dataset.events` | `dataset-ready` / `job-completed` / `job-failed` lifecycle events (§2) | Keyed by `datasetId` (ordering per dataset, not per instrument) | Long retention (e.g. 90+ days or compacted on `datasetId`+`datasetVersion`) — these are low-volume, high-value audit/discovery records. |
| `historical.dataset.manifests` *(optional split)* | Full manifest payloads, if kept separate from the lightweight lifecycle envelope to bound message size | Keyed by `datasetId` | Compacted (latest manifest per `datasetId`+`datasetVersion` key retained indefinitely). |

**Why these must not share a topic with live tick/candle events:**

1. **Throughput/volume mismatch.** Live tick/candle topics sustain continuous,
   high-frequency per-instrument publishing (potentially thousands of messages/sec
   across the instrument universe). Dataset lifecycle events are emitted at most a
   few times per backfill job (minutes-to-hours apart) — orders of magnitude lower
   volume. Co-locating them would force consumers of low-volume lifecycle events to
   filter through a high-volume stream, and would force partition/throughput sizing
   decisions for the live stream to also accommodate an unrelated, bursty workload.
2. **Ordering semantics mismatch.** Live tick/candle ordering is meaningful
   per-instrument-key and time-sensitive (out-of-order live ticks are a correctness
   bug). Dataset lifecycle events need ordering only per `datasetId` (e.g.
   `job-completed` before `dataset-ready` for the same version), a much coarser and
   different partitioning key than per-instrument live ticks — mixing them would
   force an awkward shared partition key that serves neither well.
3. **Retention semantics mismatch.** Live market-data topics are typically
   short-to-medium retention (operational replay window only — reconstruction of
   historical state is Iceberg/TimescaleDB's job, not Kafka's). Dataset lifecycle
   events are reference/audit data that downstream consumers (and future consumers
   not yet built) need to discover long after publication — they warrant long or
   compacted retention. A single topic cannot satisfy both retention policies
   without over-retaining the high-volume live stream or under-retaining the
   lifecycle events.
4. **Consumer-group isolation.** S2/S3's dataset-discovery/ingestion-orchestration
   consumers should not need to co-locate consumer-group offset management with
   (and be exposed to backpressure from) the live tick/candle consumer paths used
   for real-time analytics — operationally these are different concerns with
   different failure/alerting profiles.
5. **Schema/versioning independence.** The live tick/candle event schema evolves
   independently of the dataset manifest schema (§2.8); a single shared topic would
   couple their schema-registry subjects and versioning cadence unnecessarily.

## 4. Why This Is Additive, Not a Replacement

This contract does not change:
- The existing `historical_candles` TimescaleDB table or its schema.
- The existing `historical.candles` Iceberg table, partitioning, or schema.
- The existing `BackfillAuditRecord` / `GET /jobs/{jobId}/reconciliation` REST
  endpoint (the manifest's `qualitySummary`/`missingDataSummary`/
  `completenessStatus` fields are a direct re-projection of that existing record,
  not a new, parallel source of truth).
- The existing job/chunk state machine in `historical/backfill/*`.

It only adds: (a) a manifest **schema** that packages existing job/reconciliation/
Iceberg metadata into one consumer-facing document, and (b) two new Kafka topics
(§3) to **announce** manifests and lifecycle transitions to S2/S3, implemented as a
thin event-publishing layer on top of the existing `HistoricalDataServiceImpl`
job-completion/reconciliation code paths — no new ingestion, validation, or
persistence logic.

## 5. Why The Manifest Must Describe More Than Plain Candles

The 29-page options-engine specification (S2/S3-adjacent; consulted only to inform
what S1 must be able to describe, not to design S2/S3 internals) describes, in its
Section 8 ("Short-Horizon Option Premium Prediction and Forecasting Concepts"), a
multi-horizon (5m/15m/30m/60m) forecasting feature set whose inputs include:
Order Book Imbalance (OBI), Trade Flow Imbalance (TFI), 5-level order-book
microprice deviation, NIFTY futures basis velocity `d(F−S)/dt`, strike-level ΔOI /
volume velocity, and Put-Call Ratio velocity. None of these can be computed by S2/S3
from plain OHLCV candles alone. For S1's historical datasets to be useful inputs to
that downstream feature set, the manifest's `datasetCategory` enum (§1) and
`instruments[]`/`storageLocation` fields must be able to describe, as **distinct,
independently-versioned dataset categories** (not bundled into one undifferentiated
"candles" dataset):

| `datasetCategory` | Why it's needed (traced to spec §8 feature inputs) |
|---|---|
| `TICK` | Required for order-book-level OBI/TFI/microprice reconstruction at 5-second or finer granularity (spec's "Next 5 Minutes" horizon). Tick-level depth presence must be describable per dataset — many historical ranges will only have candle-level data, not tick/depth data, and the manifest must make that absence explicit rather than silently omitting the category. |
| `OPEN_INTEREST` | Strike-level OI time series, required for ΔOI/volume velocity and short-covering-vs-fresh-writing signals (spec's "Next 15 Minutes" horizon). Must be its own dataset category with its own completeness/gap tracking, since OI update cadence and gap patterns differ from price candles. |
| `FUTURES_BASIS` | NIFTY futures basis `(F−S)` time series, required for basis velocity `d(F−S)/dt` (spec's 5-minute horizon) and VRP-type signals (60-minute horizon). Requires joint futures+spot/index alignment that a plain per-instrument candle dataset does not capture. |
| `OPTION_CHAIN_SNAPSHOT` | Full-chain strike/OI/IV snapshots at a point in time, needed for Put-Call Ratio velocity, 25-Delta Risk Reversal, and skew-based signals (15–30 minute horizons) — a cross-sectional (not single-instrument time-series) dataset shape that the manifest's `instruments[]` array (§1.1) is explicitly designed to represent. |
| `CANDLE` | Standard OHLCV, still the base case and required input to VWAP-reversion and realized-variance-ratio features (15-minute horizon). |

This is why `datasetCategory`, `tradingSessionsCovered`, and the multi-instrument
`instruments[]` shape are first-class manifest fields rather than an afterthought:
a single candle-only manifest model would be structurally unable to describe the
tick/OI/basis/chain-snapshot datasets that downstream forecasting features actually
depend on, even though S1 itself does not compute or interpret those features.

## 6. Worked Example Manifest (ILLUSTRATIVE ONLY — NOT A CAPTURED REAL PAYLOAD)

Scenario: a 1-year, 5-minute-candle backfill of the NIFTY monthly options chain,
completed with two small provider-side gaps.

```jsonc
{
  "envelopeVersion": "1.0",
  "eventId": "6c6b7e2a-2e3e-4d1a-9b7a-7f6f2a9d4e21",
  "eventType": "dataset-ready",
  "datasetId": "nifty-options-5m-2025",
  "datasetVersion": 2,
  "jobId": "a3f1c9d4-8b2e-4a7f-9c1d-2e5b8f3a6d70",
  "emittedAt": "2026-01-05T03:12:47Z",
  "versionRelation": "CORRECTION",
  "manifest": {
    "datasetId": "nifty-options-5m-2025",
    "datasetVersion": 2,
    "jobId": "a3f1c9d4-8b2e-4a7f-9c1d-2e5b8f3a6d70",
    "provider": "KITE",
    "sourceLineage": {
      "provider": "KITE",
      "providerRequestIds": ["kite-req-88213", "kite-req-88214"],
      "retrievedAt": "2026-01-05T02:58:03Z"
    },
    "exchange": "NSE_FNO",
    "assetClass": "OPTIONS",
    "dateRange": { "from": "2025-01-01", "to": "2025-12-31" },
    "tradingSessionsCovered": 248,
    "interval": "5m",
    "datasetCategory": "CANDLE",
    "instruments": [
      { "canonicalInstrumentId": "NSE_FNO:NIFTY:OPT:2025-01-30:21000:CE", "recordCount": 18130 },
      { "canonicalInstrumentId": "NSE_FNO:NIFTY:OPT:2025-01-30:21000:PE", "recordCount": 18130 }
    ],
    "storageLocation": {
      "type": "ICEBERG",
      "table": "historical.candles",
      "path": "warehouse/historical/candles/data/bucket_start_time_day=2025-*/..."
    },
    "icebergSnapshotId": "8384857962523279999",
    "schemaVersion": "1.2.0",
    "instrumentMasterVersion": "2025-12-30T00:00:00Z",
    "recordCount": 36260,
    "completenessStatus": "COMPLETE",
    "qualitySummary": {
      "ohlcValidationFailures": 0,
      "duplicatesResolved": 3,
      "unexplainedGaps": 0
    },
    "missingDataSummary": [
      { "from": "2025-03-14T09:15:00Z", "to": "2025-03-14T09:30:00Z", "reason": "PROVIDER_GAP" }
    ],
    "createdAt": "2026-01-05T03:12:40Z",
    "commitTimestamp": "2026-01-05T03:11:58Z",
    "retryLineage": [
      {
        "attemptJobId": "f0a2e8b1-1234-4c9d-8e7f-abcdef012345",
        "datasetVersion": 1,
        "outcome": "SUPERSEDED",
        "reason": "Provider returned corrected OI values for 2025-03-14; version 1 flagged PARTIAL due to 2 rejected chunks."
      }
    ]
  }
}
```

## 7. Summary of Status

| Item | Status |
|---|---|
| Dataset manifest schema | PROPOSED — new, reuses existing field names/values (`canonical_instrument_id`, `schema_version`, `historical.candles`, `BackfillAuditRecord` counters) wherever an equivalent already exists |
| `dataset-ready` / `job-completed` / `job-failed` events | PROPOSED — new |
| `historical.dataset.events` / `historical.dataset.manifests` Kafka topics | PROPOSED — new, explicitly separate from existing live and archive topics |
| Idempotency / replay / version-compatibility rules | PROPOSED — new, modeled on existing upsert-precedence and Iceberg-immutability patterns already implemented |
| Underlying job/chunk/reconciliation model this builds on | **ALREADY IMPLEMENTED AND VERIFIED** (`S1_PHASE_6_HISTORICAL_INGESTION.md`) |
| Underlying Iceberg storage/schema-version/canonical-id fields this reuses | **ALREADY IMPLEMENTED AND VERIFIED** (`S1_PHASE_7_DATA_LAKE.md`) |
