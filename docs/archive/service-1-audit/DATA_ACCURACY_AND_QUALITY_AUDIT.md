# Service 1 — Data Accuracy & Data Quality Audit (Deliverable G)

> **Read-only audit. No files were modified outside `docs\service-1-audit\`.**
> Evidence labels used throughout: `VERIFIED_IN_SOURCE` (read directly in this
> repository's current code/migrations), `DOCUMENTED_NOT_LIVE_VERIFIED` (claimed in
> a prior Phase doc, re-checked against current source here), `TEST_VERIFIED` (an
> existing automated test asserts the behavior — not separately re-run in this
> audit unless stated), `BLOCKED` (cannot be verified without a running system),
> `INFERRED` (a reasonable conclusion from code structure, not an explicit
> statement in code/docs), `RECOMMENDED` (a proposal in this document, not existing
> code). No throughput/latency number in this document is a measured result; this
> environment has no running system to measure against.

This audit covers `com.marketdata.quality.*` (23 files across `anomaly`,
`deduplication`, `metrics`, `model`, `quarantine`, `rule`, `validator`),
`com.marketdata.candle.validator.*` / `com.marketdata.candle.correction.*`,
`com.marketdata.normalization.timestamp.*`, and the historical-backfill
precedence/provenance logic. Prior Phase 1/2 facts are reused from
`docs\HISTORICAL_PERFORMANCE_AND_SCALE_MODEL.md` and
`docs\HISTORICAL_STORAGE_AND_VOLUME_VALIDATION.md` and cited where applicable.

---

## 1. The quality-rule pipeline — architecture overview

`VERIFIED_IN_SOURCE` — `com.marketdata.quality.validator.MarketDataQualityValidatorImpl`
is the single orchestration point. For every `NormalizedTick`, in order:

1. **Identity check** — resolves an `Identity` record from the supplied
   `Instrument` (exchange/segment/symbol/type/versionId/active flag). A tick with
   a missing, inactive, blank, or ambiguous instrument identity is rejected before
   any rule runs (§5 below).
2. **Identity-stability check** — if a previously accepted token suddenly maps to
   a *different* resolved identity, the tick is rejected (`INSTRUMENT_IDENTITY_CHANGED`).
3. **Capacity admission** — a `Semaphore` bounded by
   `marketdata.quality.max-tracked-instruments` (default `262144`) gates how many
   distinct instrument tokens can hold quality state simultaneously; exceeding it
   rejects new (not previously seen) tokens with `QUALITY_STATE_CAPACITY_EXCEEDED`,
   while already-tracked tokens are unaffected.
4. **Deduplication** (`TickDeduplicator.isDuplicate`) — before any `QualityRule`.
5. **Out-of-order check** (`isOutOfOrder`, inline in the validator, not a
   `QualityRule`) — before any `QualityRule`.
6. **Prioritized `QualityRule` chain**, sorted by `getOrder()` ascending, short-circuits
   on the first `CRITICAL` violation.
7. **Spike/anomaly detection** (`AnomalyDetector.detectSpike`) — only runs if no
   rule in step 6 was already `CRITICAL`.
8. **State update** (`updateState`) — only on a fully accepted tick (no critical
   violation); this is the baseline the *next* tick's rules compare against.

`VERIFIED_IN_SOURCE` — a tick can leave this pipeline in exactly three outcomes:
`QualityCheckResult.valid()` (no violations), `.warning(violations)` (one or more
`WARNING`/`INFO` violations but accepted — passed downstream, violations recorded
as metrics only), or `.quarantine(violations)` (rejected — never passed downstream,
dispatched to `QuarantineHandler`).

---

## 2. Every quality rule actually implemented

All severities below are quoted from the actual `ValidationSeverity` passed in
each rule's `QualityViolationRecord` construction (`VERIFIED_IN_SOURCE`).

### 2.1 `PriceBoundsRule` (`com.marketdata.quality.rule.PriceBoundsRule`, order=1, highest priority)

- **Input fields:** `tick.lastPrice()`.
- **Logic / threshold (quoted):**
  - `price == null || price.compareTo(BigDecimal.ZERO) <= 0` → fail.
  - `price.compareTo(UPPER_HARD_CEILING) > 0` where
    `UPPER_HARD_CEILING = new BigDecimal("10000000")` (₹1 crore/share, a hard
    sanity ceiling, not an exchange circuit limit).
- **Failure conditions / types:** `ZERO_OR_NEGATIVE_PRICE`, `PRICE_OUT_OF_CIRCUIT_BOUNDS`.
- **Severity:** `CRITICAL` (both branches).
- **Recovery/quarantine:** hard quarantine — the tick is dropped (not forwarded
  downstream) and published to the Kafka quality-DLQ topic (`marketdata.quality.dlq`
  per `application.yml` — see §9 of the companion Storage/Kafka/Flink/Iceberg audit).
- **Downstream visibility:** **not received** by any downstream consumer (candle
  builder, Redis cache, live publishing topics) — only the DLQ/quarantine path sees it.
- **Note:** there is **no per-instrument/per-exchange circuit-band check** (e.g.
  NSE's actual daily circuit filter bands) — only this one flat absolute ceiling.
  `INFERRED`: this is a corruption/sanity guard, not a true exchange-circuit
  validator.

### 2.2 `SpreadIntegrityRule` (order=2)

- **Input fields:** `tick.averagePrice()`, `tick.lastPrice()`.
- **Logic / threshold (quoted):** only runs `if (tick.averagePrice() != null &&
  tick.averagePrice().compareTo(BigDecimal.ZERO) > 0)`. Then
  `maxAllowedDivergence = tick.averagePrice().multiply(new BigDecimal("0.50"))` —
  i.e., LTP may diverge from the exchange's day-average-traded-price (ATP) by at
  most 50% before failing.
- **Failure condition / type:** `CROSSED_MARKET_DEPTH` (note: this type name is
  reused/misleading — the actual check here is an LTP-vs-ATP divergence, **not**
  a bid/ask crossed-market check; no bid/ask fields are read by this rule at all).
- **Severity:** `WARNING` — the tick is **not** quarantined, it is accepted with
  the violation recorded (`QualityCheckResult.warning(...)`), so downstream
  consumers **do** receive this tick.
- **Observation:** despite the `CROSSED_MARKET_DEPTH` enum name and despite
  `market_depth` (bid/ask ladder) being captured on `market_ticks` (JSONB column,
  `VERIFIED_IN_SOURCE` — `V1__initial_schema.sql`), **no rule in this package
  actually inspects the depth/bid/ask array** for a genuine crossed-book condition
  (best-bid ≥ best-ask). This is a naming/coverage gap, not merely a theoretical one.

### 2.3 `MonotonicVolumeRule` (order=3)

- **Input fields:** `tick.totalVolume()`, previous state's `totalVolume()`.
- **Logic (quoted):** skips if `previousState == null || previousState.totalVolume()
  == 0 || tick.totalVolume() == null`; otherwise fails if
  `currentVolume < prevVolume`.
- **Failure condition / type:** `NEGATIVE_VOLUME_DELTA`.
- **Severity:** `CRITICAL` → hard quarantine.
- **This directly satisfies task item 3** ("volume should be non-decreasing
  intraday") — confirmed **present**, enforced as a hard-drop rule.

### 2.4 `TimestampFreshnessRule` (order=4)

- **Input fields:** `tick.exchangeTimestamp()`, system clock (`Clock`, injectable/testable).
- **Logic / thresholds (quoted):**
  - Future drift: fails if `exchangeTime.isAfter(systemNow.plus(maxAllowedFutureDrift))`,
    default `marketdata.quality.max-future-drift-ms:1500` (1.5s).
  - Staleness: fails if `exchangeTime.isBefore(systemNow.minus(maxAllowedStaleness))`,
    default `marketdata.quality.max-staleness-ms:10000` (10s).
- **Failure conditions / types:** `FUTURE_EXCHANGE_TIMESTAMP`, `STALE_EXCHANGE_TIMESTAMP`.
- **Severity:** `WARNING` for both — the tick **is still accepted and forwarded**
  downstream with the violation only recorded as a metric/audit flag, **not** quarantined.
- **Downstream visibility:** received by downstream consumers despite the flagged
  staleness/future-skew — this is a soft/observational rule only.

### 2.5 `OpenInterestSanityRule` (order=5)

- **Input fields:** `tick.openInterest()`, previous state's `openInterest()`.
- **Logic / threshold (quoted):** skips if
  `previousState == null || previousState.openInterest() == 0 || tick.openInterest() == null`;
  fails if `prevOi > 100000 && currentOi == 0` — i.e. only flags a sudden
  collapse from a *liquid* contract (prior OI > 100,000) to exactly zero mid-day.
- **Failure condition / type:** `ANOMALOUS_OI_COLLAPSE`.
- **Severity:** `WARNING` — tick accepted and forwarded, not quarantined.
- **This directly satisfies task item 3** ("OI should not be negative"): there is
  **no explicit `OI < 0` check anywhere** in this rule or any other quality rule —
  `openInterest()` is a `Long` compared only for the `== 0` collapse case above.
  A negative OI value is **not independently rejected** by this rule.
  `VERIFIED_IN_SOURCE` — absence confirmed by reading the full rule; no other file
  in `com.marketdata.quality.*` references `openInterest` with a negative-value
  check. (Nullability/negativity of OI prior to quality validation is governed
  only by whatever the upstream binary decoder/normalizer produces, which is
  outside this package's scope and not audited here.)

### 2.6 `SpikeFilter` (anomaly detector, `com.marketdata.quality.anomaly.SpikeFilter`)

This is the only `AnomalyDetector` implementation wired into the pipeline
(`AnomalyDetector` is a single-method interface; `SpikeFilter` is its sole
`@Component`). Read in its **current** state per the task's instruction (noted
elsewhere as recently touched).

- **Input fields:** `currentTick.lastPrice()`, `previousState.lastPrice()`
  (the last **accepted** baseline, not the last raw tick).
- **Logic / threshold (quoted):**
  - `maxAllowedSingleTickJumpPercent` — configurable via
    `marketdata.quality.max-single-tick-jump-percent:15.0` (default 15%).
  - `jumpVsAcceptedBaseline = |current - prevAccepted| / prevAccepted * 100`.
  - If `jumpVsAcceptedBaseline <= threshold`: pass, clear any pending-sustained-move state.
  - If it exceeds the threshold: the filter checks whether this tick **agrees**
    (within the same threshold) with the *immediately preceding quarantined tick*
    for the same instrument token, tracked in a `PendingSustainedMove` record
    (`lastObservedPrice`, `consecutiveAgreeingTicks`).
  - If `consecutiveAgreeingTicks >= sustainedMoveConfirmationTicks` (configurable,
    default `marketdata.quality.spike-sustained-move-confirmation-ticks:3`), the
    tick is **accepted** (treated as a confirmed genuine price-level move, not a
    spike) and the quality-state baseline is allowed to advance.
  - Otherwise, the tick is quarantined as a spike and the pending-streak counter increments.
- **Failure condition / type:** `ABNORMAL_PRICE_SPIKE`.
- **Severity:** `CRITICAL` → hard quarantine (while still within the
  sustained-move confirmation window).
- **Design rationale documented in-code:** the sustained-move confirmation exists
  specifically to prevent indefinite quarantine of a legitimate step-change (the
  code comment cites a live incident: "60 consecutive quarantines for one
  instrument, all `ABNORMAL_PRICE_SPIKE` against a single ~35-minute-stale
  baseline"). This is a real, non-hypothetical bug fix, not speculative hardening.
- **Algorithm classification:** this is a **simple percentage-jump threshold with
  sustained-move confirmation**, not a statistical (e.g. z-score, rolling
  stddev, EWMA-band) spike detector. There is no volatility-adjusted or
  liquidity-adjusted threshold — the 15% figure is flat across all instruments
  (an at-the-money liquid NIFTY future and a thin, far-OTM option strike use the
  identical threshold).
- **`PriceVelocityTracker`** (`com.marketdata.quality.anomaly.PriceVelocityTracker`)
  computes a %/second velocity metric but **`VERIFIED_IN_SOURCE`: it has no
  callers anywhere in `src/main`** (confirmed via repository-wide search — the
  only reference to the class is its own file). It is **dead code**, not part of
  the active anomaly-detection pipeline, and does not currently affect any tick's
  accept/reject outcome.

### 2.7 Identity/capacity rejections (inline in `MarketDataQualityValidatorImpl.reject`, not a `QualityRule`)

- **Failure condition / types:** `INSTRUMENT_IDENTITY_UNAVAILABLE`,
  `INSTRUMENT_IDENTITY_CHANGED`, `QUALITY_STATE_CAPACITY_EXCEEDED`.
- **Severity:** `CRITICAL` (hard-coded in `reject()`).
- **Recovery:** quarantine + Kafka DLQ publish (§5 confirms this answers task
  item 5 — "does quality validation reject ticks with unresolvable/unknown
  instrument IDs?" — **yes**, in `MarketDataQualityValidatorImpl`, not a
  separate `rule` class).

### 2.8 Deduplication rejection (`TickDeduplicator`, not a `QualityRule`)

- **Failure condition / type:** `DUPLICATE_TICK_PAYLOAD`.
- **Severity:** `INFO` (the only `INFO`-severity rejection in the pipeline).
- **Recovery:** `QualityCheckResult.quarantine(...)` is returned (`isQuarantined=true`,
  `isValid=false`), **but** `validateLocked` passes `publishToQuarantine=false` for
  this specific branch — i.e. a duplicate is dropped **silently, without a DLQ
  publish**. This is an explicit, documented design choice (code comment:
  "duplicate-payload drops are quarantined but were never, and still are not,
  sent to the DLQ topic"), not an oversight found by this audit — but worth
  flagging: `QualityCheckResult.isQuarantined()==true` for duplicates does **not**
  imply a DLQ record exists for every quarantined tick; only `CRITICAL` rule/spike/
  identity rejections reach the DLQ.

### 2.9 Out-of-order rejection (inline, not a `QualityRule`)

- **Input fields:** `tick.systemIngressTimestamp()`, `tick.exchangeTimestamp()`,
  `tick.timestampSource()`, vs. `previous.lastIngressTimestamp()` /
  `previous.lastReliableExchangeTimestamp()`.
- **Logic (quoted):** fails if the new ingress timestamp precedes the previous
  accepted ingress timestamp, **or** if the tick's timestamp source is
  `EXCHANGE_WIRE` and its exchange timestamp precedes the last *reliable*
  (exchange-wire-sourced only) accepted exchange timestamp.
- **Failure condition / type:** `OUT_OF_ORDER_TICK`.
- **Severity:** `CRITICAL` → hard quarantine, **with** DLQ publish (this branch is
  outside the dedup "never publish" carve-out).
- **This directly answers task item 7** ("duplicate/out-of-order data handling"):
  out-of-order ticks are hard-rejected and DLQ'd; duplicates are hard-rejected and
  silently dropped (no DLQ, no downstream delivery either way).

---

## 3. Severity model

`VERIFIED_IN_SOURCE` — `ValidationSeverity` is a 3-value enum with **inline
documentation of intended semantics** (`ValidationSeverity.java`):
```java
public enum ValidationSeverity {
    INFO,       // Minor observation (e.g., zero volume on illiquid far OTM strike)
    WARNING,    // Potential latency delay or unusual velocity (tick allowed with audit flag)
    CRITICAL    // Corrupt tick (Negative price, crossed spread, negative volume) -> Hard drop to DLQ
}
```
The distinction **does exist in code** and is **enforced consistently**:
`MarketDataQualityValidatorImpl` only quarantines on `CRITICAL` (the `for` loop
over rules `break`s on the first critical violation; `WARNING`/`INFO` violations
accumulate into the `warning(...)` result without blocking). This is a genuine,
functioning two-tier (soft-allow vs. hard-drop) quality gate, not merely a
cosmetic label.

| Severity | Rules that can emit it | Tick fate |
|---|---|---|
| CRITICAL | `PriceBoundsRule`, `MonotonicVolumeRule`, `SpikeFilter`, identity/capacity rejects, out-of-order reject | Quarantined, DLQ-published (except dedup, see §2.8) |
| WARNING | `SpreadIntegrityRule`, `TimestampFreshnessRule`, `OpenInterestSanityRule` | Accepted, forwarded downstream, violation recorded in metrics only |
| INFO | Duplicate-tick rejection only | Quarantined but **not forwarded and not DLQ'd** (silently dropped) |

---

## 4. Quarantine / DLQ mechanics

`VERIFIED_IN_SOURCE` — `KafkaDlqQuarantineHandler` (the sole `QuarantineHandler`
implementation):

- Resolves a best-effort `canonicalId` via `CanonicalInstrumentIdResolver`
  (nullable — never blocks on a cache miss).
- Builds a `QuarantineEnvelope` (quarantine id, instrument token, timestamp,
  rejected tick payload, full violation list, pipeline source, provider,
  canonical id, retry/failure metadata).
- Publishes asynchronously to the `qualityDlq` Kafka topic
  (`marketdata.quality.dlq` per `application.yml`), partitioned via the same
  `PartitionKeyResolver` used for normal event publishing (canonical-id-first,
  provider-qualified-token fallback).
- **On Kafka publish failure:** falls back to `FallbackDiskSpooler` (fsync'd disk
  append) so the quarantined tick is never silently lost. If **both** the Kafka
  publish and the disk spool fail, this is recorded as a critical metric
  (`metrics.recordSpoolWriteFailure()`) and logged at `ERROR` — explicitly
  documented in code as "LOST" and "no remaining durability path," i.e. the
  implementation is honest about this residual failure mode rather than claiming
  false durability.
- Per-violation-type sample logging is rate-limited (60s per violation type) to
  avoid log flooding under a sustained quarantine burst.
- **Known gap, documented in code** (`QuarantineEnvelope` Javadoc): the disk-spool
  replay engine (`SpoolReplayEngine`) does **not** currently increment
  `retryCount`/`lastFailureAt` on each failed replay attempt of an
  already-spooled record — explicitly flagged as follow-up work in the source,
  not silently glossed over.

**Downstream consumer visibility for quarantined ticks:** `VERIFIED_IN_SOURCE` —
a quarantined tick is **excluded from every live-serving path**: it does not reach
`CandleBuilder`/candle aggregation, does not update `RedisQuoteCacheWriter`'s
quote cache, and is not forwarded to the normalized-tick Kafka topic. It exists
only in the `marketdata.quality.dlq` topic (or disk spool) for offline audit/replay.

---

## 5. Contract identity correctness

`VERIFIED_IN_SOURCE` — answered in §2.7: `MarketDataQualityValidatorImpl.Identity.from()`
rejects (returns `null`, triggering `INSTRUMENT_IDENTITY_UNAVAILABLE`) when the
supplied `Instrument` is `null`, its token doesn't match the tick's token, its
`versionId()` is null, it is inactive, or its exchange/segment/trading-symbol
fields are blank. A previously-accepted token whose resolved identity changes
(e.g. instrument-master reload reassigning a token) triggers
`INSTRUMENT_IDENTITY_CHANGED`. Both are `CRITICAL` → hard quarantine. **This
confirms the Phase-prior claim that unknown/unresolvable instrument identities
are rejected, and locates it precisely in `MarketDataQualityValidatorImpl`, not
a separate `rule/` class** — this is enforced as inline validator logic with its
own `Identity` record, outside the `QualityRule` list/priority-order mechanism.

---

## 6. Candle correctness

### 6.1 `DefaultCandleIntegrityValidator` (`com.marketdata.candle.validator`)

`VERIFIED_IN_SOURCE` — the exact checks (quoted):
```java
boolean highValid = h.compareTo(o) >= 0 && h.compareTo(cl) >= 0 && h.compareTo(l) >= 0;
boolean lowValid = l.compareTo(o) <= 0 && l.compareTo(cl) <= 0;
boolean volumeValid = c.volume() >= 0;
```
i.e. `high >= max(open, close, low)`, `low <= min(open, close)`, `volume >= 0`.
This **is exactly** the invariant named in the task ("high >= max(open,close),
low <= min(open,close)"), confirmed present. `isValid()` is a pure boolean check;
`validateOrThrow()` logs a structured `ERROR` with full OHLCV context and throws
`IllegalArgumentException` on violation — used as a hard invariant gate inside
`CandleCorrectionEngine` (below), not merely advisory.

**Gap:** no explicit OI or null-field-beyond-OHLC check in this validator beyond
the null-guard (`if (o == null || h == null || l == null || cl == null) return
false;`) — it is purely an OHLCV structural check, not a full candle-quality
rule set (no check against the originating ticks' quality-pipeline violations,
no cross-check against `tickCount`).

### 6.2 `CandleCorrectionEngine` (`com.marketdata.candle.correction`, implements `LateTickHandler`)

`VERIFIED_IN_SOURCE` — handles a late-arriving tick for an already-closed candle
bucket: loads the existing persisted `CandleBar`, recomputes `high`/`low` against
the late tick's price (close is documented as invariant "unless the late tick had
later nanos" — but the actual code **always** keeps `old.close()`, i.e. close is
never revised by this path despite the comment's conditional phrasing — a minor
comment/code mismatch, not a correctness bug since OHLC invariants are still
re-validated), updates OI if the late tick's OI is positive, increments
`tickCount`, marks `isCorrected=true`/`isSynthetic=false`, and **calls
`validator.validateOrThrow(corrected)` before persisting** — so a correction that
would itself violate the OHLC invariant throws and is never persisted. A
`CandleCorrectionRecord` (old vs. new state + reason `"LATE_EXCHANGE_TICK_INSERTION"`)
is saved alongside, and a correction event is published **only after** the
DB transaction commits (`@TransactionalEventListener(AFTER_COMMIT)` in
`CandleCorrectionPublishingListener`) — so Kafka never sees a correction that
failed to persist.

### 6.3 `GapImputationService` (`com.marketdata.candle.correction`)

`VERIFIED_IN_SOURCE` — generates **synthetic** candle bars to fill gaps between
the previous candle's end and the current bucket start, using
`CandleBar.createSyntheticGap(...)` with the previous candle's **close price**
carried forward (flat O=H=L=C) and previous OI carried forward, marked
`isSynthetic=true`. This is explicit gap-filling/imputation of missing candle
buckets (not missing field values within a real tick) — distinct from, and not
a violation of, the "never fabricate values" principle this audit applies to
*tick-level* fields in its recommendations (§13), because a synthetic gap candle
is structurally tagged (`is_synthetic=true` column, `VERIFIED_IN_SOURCE` —
`market_candles_1m.is_synthetic`) and is explicitly overridable by a later
real/historical candle for the same bucket (see §8's upsert precedence:
historical backfill is allowed to overwrite a row where
`is_synthetic = TRUE` even if its `data_source` is otherwise `LIVE`).

---

## 7. Timestamp correctness (`ExchangeTimestampNormalizer`)

`VERIFIED_IN_SOURCE` — current state of
`com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer`:

1. **Packet types that never carry a wire exchange timestamp** (`LTP`, `QUOTE`
   raw tick types) resolve directly to `TimestampSource.MISSING` with the system
   ingress timestamp substituted — **not** a validation failure, a structural fact
   about the wire protocol. (Code comment explicitly documents that `INDEX_QUOTE`
   is deliberately excluded from this blanket rule because Kite's 32-byte index
   variant *does* carry a timestamp, while the 28-byte variant doesn't — the
   decoder, not this normalizer, already nulls it out when absent.)
2. **Null or pre-2020-epoch timestamps** (`MIN_VALID_EXCHANGE_INSTANT = Jan 1,
   2020`) → `TimestampSource.MISSING`, exchange timestamp discarded in favor of
   ingress time.
3. **Future-skew clamping:** if the raw exchange timestamp is after
   `ingressTimestamp + MAX_PERMISSIBLE_CLOCK_SKEW_MS`
   (`MarketTimeConstants.MAX_PERMISSIBLE_CLOCK_SKEW_MS`), it is **clamped** to the
   ingress timestamp (`TimestampSource.CLAMPED_SKEW`) rather than rejected or
   trusted as-is.
4. Otherwise: trusted, tagged `TimestampSource.EXCHANGE_WIRE`.

**Out-of-order handling specifically:** this normalizer does **not** itself
detect/reject out-of-order timestamps — that is `MarketDataQualityValidatorImpl`'s
job (§2.9), which only compares against the **last reliable** (i.e.
`EXCHANGE_WIRE`-sourced) accepted timestamp, explicitly **skipping** the
out-of-order comparison for ticks whose source is `MISSING` or `CLAMPED_SKEW`
(their timestamp is not trustworthy enough to use as an ordering key — only the
ingress-timestamp monotonicity check applies to them). This is a deliberate,
layered design: the normalizer decides *trustworthiness*, the validator decides
*ordering*, using only trustworthy timestamps for the exchange-time comparison.

---

## 8. Historical/live consistency — upsert precedence (re-verifying the Phase 2 claim)

`VERIFIED_IN_SOURCE` — re-checked `JdbcHistoricalBackfillRepository.batchUpsertHistoricalCandles`
(current code), which the Phase 2 docs referenced as "LIVE-vs-HISTORICAL upsert
precedence already implemented." Quoted SQL:
```sql
INSERT INTO market_candles_1m (... data_source, source_provider, source_updated_at)
VALUES (..., 'HISTORICAL', :provider, NOW())
ON CONFLICT (bucket, instrument_token, timeframe) DO UPDATE SET
    ...
    data_source = 'HISTORICAL',
    source_provider = EXCLUDED.source_provider,
    source_updated_at = NOW()
WHERE market_candles_1m.data_source <> 'LIVE'
   OR market_candles_1m.is_synthetic = TRUE
```
**Claim confirmed:** the `WHERE` clause on the `ON CONFLICT ... DO UPDATE` means a
historical-backfill upsert **only overwrites** an existing row if that row is
*not* a genuine live candle (i.e. it is already `HISTORICAL`, or it is a `LIVE`
row that was only a synthetic gap-fill). A real, non-synthetic `LIVE` candle for
the same `(bucket, instrument_token, timeframe)` is **protected** — the historical
backfill INSERT silently no-ops against it via `ON CONFLICT DO UPDATE ... WHERE`
(PostgreSQL skips the `UPDATE`, and the `DO UPDATE` variant with a false `WHERE`
leaves the existing row untouched and does not insert a duplicate either, since
the conflict was already detected). **Precedence order: LIVE (real) > HISTORICAL
> LIVE (synthetic gap-fill)**, which is a sound, intentional design: a confirmed
live tick is the ground truth and must never be silently overwritten by a
backfilled value for the same bucket.

**Caveat found in this audit, not previously flagged:** this precedence protects
against **historical overwriting live**, but there is **no reverse protection**
visible in `JdbcCandleRepository`/`CandleCorrectionEngine` against a late-arriving
**live** tick's correction (§6.2) overwriting an already-`HISTORICAL` row for the
same bucket — `CandleCorrectionEngine.handleLateArrivingTick` calls
`candleRepository.upsert(corrected)` unconditionally once `existingCandleOpt` is
found, without checking `old.dataSource()` first (not inspected in the
`CandleBar` model found in this repository, which has no `dataSource` field at
all — provenance lives only in the DB row/`HistoricalCandleRecord`, not in the
in-memory `CandleBar`). In practice this scenario (a live tick for a bucket that
has already been historically backfilled) is architecturally unlikely during
normal live-market operation but is not explicitly guarded against in code; flagged
here as `INFERRED` risk, not a confirmed incident.

---

## 9. Cross-provider conflict reconciliation

`VERIFIED_IN_SOURCE` — confirmed **absent**. No file in this repository contains
reconciliation logic comparing two providers' (e.g. Kite vs. Dhan) candle/tick
values for the same instrument/time bucket. Supporting evidence:
- `application.yml`: `marketdata.provider.historical-selection: ${HISTORICAL_PROVIDER:kite}`
  — a single active historical provider, selected by configuration, not a
  multi-provider merge.
- `marketdata.provider.dhan.enabled: false` by default; Dhan's live feed is a
  **separate, Rust-sidecar-only** path per `PartitionKeyResolver`'s Javadoc
  ("Dhan and Angel One frames are forwarded to, decoded, canonicalized and
  published entirely by the Rust sidecar... and never reach this resolver").
- `source_provider` is recorded per historical candle row (§11), which would be
  the natural foundation for a future reconciliation feature, but no query/job in
  this codebase reads two different `source_provider` values for the same
  `(instrument_token, bucket, timeframe)` and compares them.

This matches the task's expectation ("Likely absent since only one historical
provider is active at a time") — **confirmed, not merely assumed**.

---

## 10. Provenance / data-revision tracking

`VERIFIED_IN_SOURCE` — confirmed present, matching the Phase 2 doc's claim:
- `market_candles_1m.data_source` (`VARCHAR(16)`, `CHECK (data_source IN ('LIVE',
  'HISTORICAL'))`, default `'LIVE'`) — added by `V7__historical_candle_provenance.sql`.
- `market_candles_1m.source_provider` (`VARCHAR(32)`, default `'LIVE'`) — same migration.
- `market_candles_1m.source_updated_at` (`TIMESTAMPTZ`, default `NOW()`).
- `market_ticks.canonical_instrument_id` (nullable `UUID`, no FK by design — see
  `V12__tick_canonical_identity_and_retention.sql`'s documented rationale: a
  cache-miss must never block/drop a tick) — this is identity provenance, not
  value-revision provenance, but relevant to the "contract identity correctness"
  theme (§5/§9).
- `candle_corrections` table (`V2__market_candles.sql`): `old_close`, `new_close`,
  `reason`, `applied_at` — an explicit revision-history table for candle
  corrections (§6.2), separate from the live/historical provenance columns.

There is **no equivalent per-tick revision table** — `market_ticks` has no
correction/supersede mechanism; a tick, once accepted, is immutable (the quality
pipeline only ever accepts-or-rejects a tick once, there is no tick "correction"
concept analogous to `candle_corrections`).

---

## 11. Quality scoring / completeness tracking

`VERIFIED_IN_SOURCE` — confirmed **absent**. A repository-wide search for
`completeness`/`Completeness` in `src/main` returns **no matches**. There is no
per-instrument, per-day, or per-session completeness-percentage computation
anywhere in the codebase. What **does** exist that is adjacent but not
equivalent:
- `QualityMetricsRecorder`/`MicrometerQualityMetrics`: counters for
  passed/quarantined/duplicate ticks and a per-violation-type counter, plus a gauge
  for "last passed tick timestamp" — these are **Prometheus metrics for
  operational monitoring**, not a stored, queryable per-instrument/per-day
  completeness score.
- `HistoricalCoverage` (`JdbcHistoricalBackfillRepository.findCoverage`): returns
  candle counts (`candle_count`, `historical_count`, `live_count`,
  `first_candle`/`last_candle`) for an instrument/timeframe/date-range — this is
  the **closest existing artifact to a completeness measure**, but it is a raw
  count/min/max, not a percentage-of-expected-candles computation (it does not
  know how many candles *should* exist for a given trading-day/timeframe
  combination, so it cannot express "92% complete" on its own — a caller would
  have to independently compute the expected count, e.g. via
  `TradingDayCalculator`, and divide).
- `CandleWatermarkScheduler`/`GapImputationService` fill **structural** gaps
  (missing buckets) at the live-ingestion boundary but do not expose a
  queryable completeness metric either.

**Confirmed: no completeness-scoring mechanism exists today**, matching the task's
expectation.

---

## 12. Stale / partial-packet handling (cross-reference)

`VERIFIED_IN_SOURCE`:
- **Freshness health indicator:** `application.yml`:
  `marketdata.health.stale-tick-threshold: 15s` feeds a Spring Boot health
  indicator group (`management.endpoint.health.group.readiness.include:
  readinessState,db,redis,marketDataHealth,dhanHistoricalProvider`) — this is a
  **service-level liveness signal** (is the feed stale overall), independent of
  and coarser-grained than the per-tick `TimestampFreshnessRule`'s 10s staleness
  check (§2.4), which is a per-tick, per-instrument quality flag.
- **Partial/malformed packets:** handled upstream in the binary decoder
  (`KiteBinaryPacketDecoder`, referenced in `ExchangeTimestampNormalizer`'s
  comment re: 28-byte vs. 32-byte index-quote variants) before a tick ever
  reaches `com.marketdata.quality.*` — out of scope of this package, not
  independently re-audited here (`BLOCKED` — would require auditing
  `com.marketdata.ingestion.*`/decoder classes, outside this deliverable's
  explicitly scoped package list).

---

## 13. `RECOMMENDED` — conceptual extensions to the existing quality framework

**Explicit constraint, honored throughout this section:** none of the following
proposals fabricate, interpolate, or estimate a missing/rejected value. Every
recommended rule either (a) rejects/flags a tick without ever synthesizing a
replacement value, or (b) operates purely as a completeness/observability layer
over already-captured data. The one exception already in the live codebase
(`GapImputationService`'s synthetic candle, §6.3) is pre-existing, explicitly
tagged `is_synthetic=true`, and is not expanded upon here.

### 13.1 `RECOMMENDED` — Bid/Ask crossed-book rule (genuine depth check)
- **Input fields:** `market_depth` JSONB best-bid/best-ask levels (already
  captured on `market_ticks` but unused by any current rule, per §2.2's gap finding).
- **Validation logic:** `best_bid_price > best_ask_price` (a true crossed book —
  distinct from the existing `SpreadIntegrityRule`'s LTP-vs-ATP divergence check).
- **Failure condition:** reuse `CROSSED_MARKET_DEPTH` for its originally-intended
  purpose, or introduce a new, more precisely named type (e.g.
  `GENUINE_CROSSED_BOOK`) to avoid overloading the existing enum constant with
  two unrelated meanings.
- **Severity:** `CRITICAL` (a crossed book from the exchange wire is almost
  always a decode/transcription error, not a real market state).
- **Recovery/quarantine:** hard quarantine + DLQ, consistent with other
  `CRITICAL` rules.
- **Downstream impact:** rejected ticks are invisible downstream, same as other
  critical rejections — no value is invented to "fix" the crossed book.

### 13.2 `RECOMMENDED` — Negative/implausible Open Interest rule
- **Input fields:** `tick.openInterest()`.
- **Validation logic:** `openInterest() != null && openInterest() < 0`.
- **Failure condition:** new type, e.g. `NEGATIVE_OPEN_INTEREST`.
- **Severity:** `CRITICAL`.
- **Recovery:** hard quarantine + DLQ. Directly closes the gap identified in §2.5.
- **Downstream impact:** the specific tick is dropped; OI state is not
  back-filled or estimated — the next valid tick simply becomes the new baseline.

### 13.3 `RECOMMENDED` — Volatility-adjusted spike threshold
- **Input fields:** `currentTick.lastPrice()`, a rolling realized-volatility
  estimate per instrument (e.g. a bounded-window stddev of recent accepted
  percentage returns — computed only from already-accepted ticks, never
  interpolated).
- **Validation logic:** replace `SpikeFilter`'s flat 15% threshold with a
  per-instrument-class or per-liquidity-tier band (e.g. wider tolerance for thin,
  far-OTM option strikes vs. tight tolerance for NIFTY futures), still using the
  existing sustained-move confirmation mechanism unmodified.
- **Failure condition/severity:** same `ABNORMAL_PRICE_SPIKE` / `CRITICAL`.
- **Recovery:** unchanged (hard quarantine). This is a threshold-calibration
  refinement, not a new accept/reject mechanism, and does not fabricate any value.

### 13.4 `RECOMMENDED` — Per-instrument/per-day completeness tracking
- **Input fields:** accepted-candle count per `(instrument_token, trading_date,
  timeframe)` (derivable from existing `market_candles_1m` rows, no new capture needed),
  cross-referenced against an **expected** candle count computed from
  `TradingDayCalculator`/`MarketTimeConstants` session-length constants (already
  present in the codebase — see `exchange_holidays`/`special_trading_sessions`
  tables, `V1__initial_schema.sql`).
- **Validation logic:** `completeness_pct = actual_candle_count / expected_candle_count * 100`,
  computed as a batch/scheduled job (e.g. end-of-day), not inline in the hot path.
- **Failure condition:** below a configurable completeness floor (e.g. <95%) →
  raise an operational alert; this is **observability, not a tick-rejection
  rule** — it must never retroactively synthesize the missing candles to "fix"
  the score (the existing `is_synthetic` gap-fill mechanism already exists and
  is separate/pre-existing; this recommendation is about *measuring* gaps, not
  creating more synthetic data).
- **Severity:** N/A (reporting-only, not part of the tick accept/reject pipeline).
- **Downstream impact:** none on live serving; purely an added monitoring/alerting
  surface for data-quality dashboards, closing the gap found in §11.

### 13.5 `RECOMMENDED` — Explicit genuine-crossed-depth-vs-ATP-divergence enum split
- Rename/split `CROSSED_MARKET_DEPTH` into two distinct enum values (one for
  §2.2's existing ATP-divergence check, one for §13.1's new genuine depth check)
  so DLQ/metrics consumers can distinguish the two failure modes — a
  code-hygiene recommendation, not a new validation capability, included here
  because it directly affects how operators interpret existing quarantine data.

### 13.6 `RECOMMENDED` — Cross-provider reconciliation (future-proofing only)
- **Scope-gated:** only relevant once a second historical provider is
  simultaneously active for the same instrument (§9 confirms this is not
  currently the architecture). If/when it becomes so: compare
  `source_provider`-tagged candle rows for the same `(instrument_token, bucket,
  timeframe)`; on disagreement beyond a tolerance (e.g. close price differs by
  more than N basis points), flag both rows for manual review via a new
  `provider_reconciliation_conflicts` audit table — **never automatically pick
  a "winning" value and never average/interpolate** between the two providers'
  numbers, since both are independently real reported values, not estimates.
- **Severity:** reporting-only (does not block either provider's row from being
  stored — both remain queryable with their own `source_provider` tag).

---

## 14. Summary table — rules at a glance

| Rule/Check | Class | Order | Severity | Quarantine? | DLQ'd? | Downstream visible if WARNING? |
|---|---|---|---|---|---|---|
| Positive/ceiling price | `PriceBoundsRule` | 1 | CRITICAL | Yes | Yes | n/a |
| ATP divergence (mislabeled "crossed depth") | `SpreadIntegrityRule` | 2 | WARNING | No | n/a | Yes |
| Monotonic volume | `MonotonicVolumeRule` | 3 | CRITICAL | Yes | Yes | n/a |
| Future/stale exchange timestamp | `TimestampFreshnessRule` | 4 | WARNING | No | n/a | Yes |
| OI collapse (liquid→0) | `OpenInterestSanityRule` | 5 | WARNING | No | n/a | Yes |
| Price spike (sustained-move aware) | `SpikeFilter` | n/a (post-rules) | CRITICAL | Yes | Yes | n/a |
| Identity unavailable/changed | inline validator | pre-rules | CRITICAL | Yes | Yes | n/a |
| Capacity exceeded | inline validator | pre-rules | CRITICAL | Yes | Yes | n/a |
| Duplicate payload | `TickDeduplicator` | pre-rules | INFO | Yes (but not DLQ'd) | **No** | n/a |
| Out-of-order tick | inline validator | pre-rules | CRITICAL | Yes | Yes | n/a |
| Candle OHLC invariant | `DefaultCandleIntegrityValidator` | n/a (candle-level) | n/a (throws) | n/a | n/a | n/a |

---

*End of Deliverable G.*
