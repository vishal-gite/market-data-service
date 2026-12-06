# Timeframe and Correction Semantics (Final)

Resolves Correction Items B and C. Grounded in `CURRENT_STATE_VALIDATED.md` §1-§2 and §4.

## Part 1 — Multi-timeframe correctness

### 1.1 Confirmed current behavior (baseline, not to be silently changed)

- `MultiTimeFrameAggregator` produces 5m and 15m from 1m only, by pure epoch-floor bucketing (`TimeFrameBucketResolver`), no NSE session/IST/holiday awareness.
- OHLC rule: first-open, last-close, max-high, min-low. Volume: sum. OI: last value (not summed). This rule is **correct and is carried forward unchanged** into the new batch derivation job (parity requirement, §3).
- Partial/synthetic flagging exists for the 5m/15m path based on slot completeness, but **no session-close flush** exists — the day's final bucket is dropped if it doesn't end exactly on a bucket boundary coincidence.

### 1.2 Target rule — all 8 declared TimeFrame values

| Timeframe | Who derives it | New vs. existing |
|---|---|---|
| 1m | Existing live aggregator (unchanged) | Existing |
| 5m, 15m | Existing live aggregator for the **online/streaming** path (unchanged); **also** derivable by the new batch job from archived 1m for completeness/backfill/reconciliation purposes | Existing + new batch parity |
| 3m, 10m, 30m, 1h, 1d | **New**: produced only by the batch derivation job reading archived 1m candles from Iceberg | New |

The batch job is the single authority for all eight timeframes when operating over historical/archived data; the live aggregator remains the authority for the real-time 5m/15m stream used by live consumers. These two outputs must agree where they overlap (parity tests, §3) but are allowed to be produced by independently-running code paths, consistent with the existing module boundary (`flink-datalake` has no shared classpath with the main app — confirmed in the original exploration).

### 1.3 Session alignment rules (new, since none exist today)

- Trading-date boundary: IST calendar day associated with the NSE equity/derivatives session (09:15-15:30 IST normal session), using the **existing** calendar module's session-time data (not re-implemented).
- Bucket boundaries for timeframes that don't evenly divide the session length from 09:15 (e.g. 1h buckets: 09:15-10:15, 10:15-11:15, ... with a final partial 14:15-15:30 "stub" bucket) must anchor to **session start**, not midnight epoch floor — this is a deliberate change from the existing pure-epoch-floor approach, required because epoch-floor boundaries do not align with 09:15 session start for any timeframe other than those dividing evenly into the UTC/IST offset.
- **Daily (1d) candle**: one row per trading date per instrument, built from that date's full set of 1m candles (session-aware, not UTC midnight-aligned).
- **Special sessions (Muhurat)**: use the calendar module's modeled special-session window **as-is**, including its known limitation (fixed Nov-1 approximation rather than true lunar-calendar date) — Phase 5 does not correct this calendar data; it consumes whatever the calendar module currently reports, and the dataset's quality/lineage metadata must record `session_type = SPECIAL` for any date the calendar flags as such, so **consumers can see the approximation was used**, rather than it being silently indistinguishable from a normal session.
- **Early/reduced closure**: since no modeling exists (G9), the batch job treats every session as the calendar module reports it (normal or special) and does **not** invent early-closure boundaries. If a trading date's actual exchange-observed early closure is not represented in the calendar module, the resulting daily/hourly candle for that date will reflect the full nominal session window applied over whatever 1m data actually exists — which may produce a "missing data at session end" pattern rather than a wrong boundary. This is flagged, not fabricated.

### 1.4 Missing 1-minute candle handling (batch job)

- Same tolerance rule as the existing live aggregator: a higher-timeframe bucket is still produced from whatever 1m candles exist within it, flagged `is_partial = true` if fewer than the expected count are present.
- Unlike the live path, the batch job **always flushes the session's final bucket** regardless of whether a 1m candle exists exactly at the boundary (fixes the session-close-flush gap, §1.1), because batch processing operates over a bounded, already-closed trading session rather than a live stream waiting for the "next" tick.
- A completely empty bucket (zero 1m candles in range) is **not synthesized** — no row is emitted, and the gap is recorded as `MISSING_RECOVERABLE` or `UNAVAILABLE_PROVIDER_LIMITATION` on the constituent (per Part C below), never filled with a fabricated flat candle.

### 1.5 Behavioral parity tests (new requirement)

A new test suite, `TimeframeAggregationParityTest`, must assert: for a representative set of trading days with known 1m input, **both** `MultiTimeFrameAggregator`'s 5m/15m output and the batch derivation job's 5m/15m output produce identical OHLCV/OI values for every overlapping bucket. Because the two code paths live in separate Maven modules with no shared classpath (confirmed), this test runs the comparison via **golden fixture files** (serialized expected candle sets checked into both modules' test resources) rather than in-process invocation of both classes — avoiding a cross-module compile dependency while still catching semantic drift if either implementation changes independently.

### 1.6 Reconciling existing 5m/15m data — do not blindly regenerate

Existing production 5m/15m candles already exist in TimescaleDB and (via the streaming archive job) in Iceberg. The batch job must **not** unconditionally overwrite this history. Reconciliation rule:
- On first run for a given instrument/date range, the batch job checks `stale_candle_partitions` (§ Part 2) — if no stale entries exist for that scope, it **skips regeneration of 5m/15m for dates already covered** and only derives the previously-missing timeframes (3m/10m/30m/1h/1d) for that range.
- 5m/15m are only **reprocessed** for a given date/instrument when that partition is explicitly marked stale by the correction-reconciliation flow (Part 2), never opportunistically.

## Part 2 — Correction-to-Iceberg reprocessing (safe workflow)

### 2.1 Stable stale-partition identity

**`marked_stale_at` must not be the identity** — it is just a timestamp of when staleness was recorded, and using it as an identity would mean two corrections to the same candle within the same process create two indistinguishable or colliding "logical" entries depending on clock resolution, and would make idempotent re-marking impossible to detect.

Stable identity: **`(instrument_token, trading_date, timeframe)`** — the same triple already used as the natural grain of a candle bucket set for a given day. Table `stale_candle_partitions`:

```
instrument_token   BIGINT
trading_date       DATE
timeframe          VARCHAR(8)
first_marked_at    TIMESTAMPTZ
last_marked_at     TIMESTAMPTZ
correction_count   INTEGER         -- incremented on each correction event seen for this partition
status             VARCHAR(16)     -- PENDING_REPROCESS | REPROCESSING | RECONCILED
reconciled_at       TIMESTAMPTZ NULL
reconciled_by_job_id UUID NULL     -- FK -> dataset_processing_jobs.id
PRIMARY KEY (instrument_token, trading_date, timeframe)
```

### 2.2 Duplicate correction events

The correction-reconciliation Kafka consumer **upserts** on this primary key: `INSERT ... ON CONFLICT (instrument_token, trading_date, timeframe) DO UPDATE SET last_marked_at = EXCLUDED.last_marked_at, correction_count = stale_candle_partitions.correction_count + 1 WHERE status <> 'REPROCESSING'`. Receiving the same correction event twice (at-least-once Kafka delivery) is safe: the second upsert either increments the count again (acceptable — it's a counter, not a flag) or is a no-op if reprocessing is already underway (`status = 'REPROCESSING'` guard prevents the increment from racing a job pickup). The consumer itself is idempotent per Kafka message via the existing `MarketEventEnvelope` event-id dedup pattern already used elsewhere in the codebase for correction events.

### 2.3 No Iceberg MERGE/upsert — equality-delete + append is the correct mechanism

The existing write path is `FlinkSink.forRow(...).upsert(false).append()` (confirmed, append-only). For Phase 5, do **not** switch the live streaming archive job to upsert mode (that would change already-working, tested behavior for every write, far beyond the scope of fixing corrections). Instead:

1. The batch derivation/reconciliation job, when processing a `PENDING_REPROCESS` partition, issues an **Iceberg equality delete** scoped to `(instrument_token, trading_date, timeframe)` for the rows being superseded, using Iceberg's row-level delete API (equality deletes keyed on those three columns — already present as table columns, no new columns required for this mechanism).
2. In the same Iceberg transaction/commit (or an immediately following append within the same job run, accepting standard Iceberg snapshot semantics — the delete and the new append can be two sequential commits since Iceberg snapshots are themselves atomic and ordered), it appends the corrected candle rows for that partition.
3. This avoids full **partition replacement** (rewriting entire day-partitions) for a single-instrument correction, which would be far more expensive and would affect unrelated instruments sharing that day's partition file(s).

### 2.4 Failure recovery

- If the job crashes after step 1 (delete committed) but before step 2 (append committed), the partition remains marked `REPROCESSING` with no rows for that scope temporarily absent from query results. This is **acceptable and detectable** (not silently wrong) because any consumer query crossing that partition will simply see zero rows rather than stale rows, and the `stale_candle_partitions.status` remains `REPROCESSING` (not `RECONCILED`) so the next scheduled run resumes it.
- Idempotent resume: re-running step 1 (equality delete) against an already-deleted set is a no-op (no matching rows); step 2 (append) is naturally safe to retry as long as the job itself hasn't already appended in a prior crashed attempt — guarded by checking existing row count for that partition against expected count before appending, to avoid duplicate appends from a partial retry.
- Only on successful completion of both steps does the job transactionally (in Postgres) set `status = 'RECONCILED'`, `reconciled_at`, `reconciled_by_job_id`, matching the lineage-before-completion rule in `DATASET_VERSIONING_AND_LINEAGE.md` §6.

### 2.5 What this does NOT do

- It does not introduce Iceberg MERGE INTO / full row-level MERGE statements (not natively available via the Flink/Java Iceberg API used here without a Spark/Trino engine, which is explicitly not being introduced). Equality-delete + append achieves the same end correctness with the existing engine.
- It does not retroactively change the live streaming archive job's write mode.
- It does not attempt sub-day partition replacement; granularity is exactly `(instrument_token, trading_date, timeframe)`, matching the identity in §2.1.

## Part 3 — Provider availability status (cross-reference)

The tri-state (now four-state, including `UNKNOWN`/`NOT_EVALUATED`) status used throughout §1.4 and dataset constituents is formally defined in `DATABASE_AND_KAFKA_CONTRACTS.md` and `GAP_ANALYSIS_CORRECTED.md`; this document only specifies *when* each state is assigned during timeframe derivation:
- `AVAILABLE`: 1m source data exists and covers the bucket per §1.4 tolerance.
- `MISSING_RECOVERABLE`: coverage ledger indicates the gap is within a range the backfill engine has not yet attempted/completed.
- `UNAVAILABLE_PROVIDER_LIMITATION`: coverage ledger or job history indicates the backfill engine attempted this range and the provider could not supply it (e.g. expired-contract history beyond provider retention, or Dhan ATM-relative rolling-option limitation) — never inferred, only propagated from existing, already-recorded provider-limitation evidence.
- `UNKNOWN / NOT_EVALUATED`: the derivation job has not yet attempted to resolve coverage for this bucket (distinguishes "we checked and it's missing" from "we haven't checked yet" — same discipline as the existing `MissingDataEvaluationStatus` from Phase 4.3).
