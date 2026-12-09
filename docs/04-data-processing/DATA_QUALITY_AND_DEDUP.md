# Data Quality, Deduplication, Out-of-Order Handling, and Quarantine/DLQ (Service 1 — Market Broker Data Cluster, MBDC)

This document describes how Service 1 (the real-time market-data ingestion/normalization
service, `src\main\java\com\marketdata\...`) detects duplicate ticks, handles out-of-order /
late-arriving data, validates tick quality, and routes bad data to quarantine/DLQ. Every claim
below is grounded in the source files listed in [Source files inspected](#8-source-files-inspected).
Where the code does not implement something (e.g. a generic streaming watermark), this is stated
explicitly rather than inferred.

## 1. Overview

The quality pipeline runs synchronously, per tick, inside
`MarketDataQualityValidatorImpl.validate(NormalizedTick, String, Instrument)`. It is invoked
before a tick is handed to downstream candle aggregation / publishing. The decision tree per tick,
in the order actually executed in `validateLocked(...)`, is:

1. Resolve/validate instrument **identity** (reject if missing/ambiguous/changed).
2. Check **capacity** of the per-instrument state table (reject if exceeded).
3. Check **duplicate** payload via `TickDeduplicator.isDuplicate(tick)`.
4. Check **out-of-order** via `isOutOfOrder(tick, prevState)`.
5. Run all `QualityRule`s in ascending `getOrder()`, stopping at the first `CRITICAL` violation.
6. If nothing critical so far, run `AnomalyDetector.detectSpike(...)` (price-spike check).
7. If still not critical: update per-token state, record as "accepted" in the deduplicator, record
   `recordTickPassed()`, and return `valid()` (or `warning()` if only non-critical violations were
   collected).
8. If critical/quarantined at any step: `QuarantineHandler.handleQuarantine(...)` is invoked
   (outside the per-instrument lock) to publish to the Kafka quality DLQ topic.

```mermaid
flowchart TD
    A[NormalizedTick] --> B{Identity resolvable?<br/>MarketDataQualityValidatorImpl.Identity}
    B -- no/changed --> Q1[Quarantine:<br/>INSTRUMENT_IDENTITY_UNAVAILABLE /<br/>INSTRUMENT_IDENTITY_CHANGED]
    B -- yes --> C{State capacity<br/>available? Semaphore admission}
    C -- no --> Q2[Quarantine:<br/>QUALITY_STATE_CAPACITY_EXCEEDED]
    C -- yes --> D{TickDeduplicator<br/>.isDuplicate?}
    D -- yes --> Q3[Quarantine INFO:<br/>DUPLICATE_TICK_PAYLOAD<br/>metrics.recordDuplicateDropped]
    D -- no --> E{isOutOfOrder?<br/>vs TickSanityState}
    E -- yes --> Q4[Quarantine:<br/>OUT_OF_ORDER_TICK]
    E -- no --> F[Run QualityRule list<br/>in getOrder&#40;&#41; order]
    F -- CRITICAL violation --> Q5[Quarantine:<br/>violation.violationType&#40;&#41;]
    F -- none critical --> G{AnomalyDetector<br/>.detectSpike SpikeFilter}
    G -- CRITICAL --> Q6[Quarantine:<br/>ABNORMAL_PRICE_SPIKE]
    G -- none/WARNING --> H[updateState&#40;&#41;<br/>deduplicator.recordAccepted&#40;&#41;<br/>metrics.recordTickPassed&#40;&#41;]
    H --> I[valid&#40;&#41; or warning&#40;&#41;<br/>-> downstream candle aggregation / publishing]
    Q1 & Q2 & Q3 & Q4 & Q5 & Q6 --> J[QuarantineHandler<br/>.handleQuarantine&#40;&#41;<br/>= KafkaDlqQuarantineHandler]
    J --> K[Kafka topic: qualityDlq<br/>QuarantineEnvelope]
    J -- Kafka publish fails --> L[FallbackDiskSpooler<br/>.spoolToFile]
    L -- spool also fails --> M[metrics.recordSpoolWriteFailure<br/>log ERROR: tick LOST]
```

## 2. Duplicate detection

**Class:** `MemoryBoundedTickDeduplicator implements TickDeduplicator`
(`src\main\java\com\marketdata\quality\deduplication\MemoryBoundedTickDeduplicator.java`).

### Key derivation

The dedup key is **not** a hash of the whole tick — it is scoped per `instrumentToken`:

- Store: `ConcurrentHashMap<Long, Long> tokenSignatureCache` — maps `instrumentToken` → a single
  `long` "fast signature" of the *last seen* payload for that token.
- The signature (`computeFastSignature`) is a 31-multiplier rolling hash combining:
  - `instrumentToken`
  - `lastPrice` (`BigDecimal.hashCode()`, or `0` if null)
  - `totalVolume` (nullable-long encoding: a presence flag then `Long.hashCode(value)`)
  - `openInterest` (same nullable-long encoding)
  - `exchangeTimestamp.toEpochMilli()` (or `0` if null)
- A tick is a duplicate **iff** the token already has a stored signature **and** that signature
  equals the newly computed one — i.e. it is a single-slot "last value" cache per instrument, not a
  sliding window or a set of recently-seen hashes.

```pseudo
function isDuplicate(tick):
    signature = hash(token, lastPrice, totalVolume, openInterest, exchangeTimestamp)
    previous  = tokenSignatureCache.get(tick.instrumentToken)
    return previous != null AND previous == signature
```

### Bound / eviction strategy

- `maxTrackedInstruments` (config `marketdata.quality.max-tracked-instruments`, default
  `262144`) bounds the **number of distinct instrument tokens** tracked, not the number of ticks
  or a time window.
- `recordAccepted(tick)`:
  - First attempts `tokenSignatureCache.replace(token, signature)` — a lock-free fast path that
    only succeeds if the token is *already* tracked (simply overwrites its one signature slot).
  - If the token is new, it synchronizes on the map itself, re-checks `containsKey`, and if the
    map has reached `maxTrackedInstruments` it **throws `IllegalStateException`** ("Deduplication
    state capacity reached") rather than silently evicting an older entry — there is **no LRU/TTL
    eviction**; once the cache is full, no further *new* instruments can be dedup-tracked until
    `clear()` is called.
- `clear()` wipes the whole map (also `synchronized` on the map).

```pseudo
function recordAccepted(tick):
    signature = hash(...)
    if tokenSignatureCache.replace(token, signature) succeeded:
        return                      // existing token: slot just updated, lock-free
    synchronized(tokenSignatureCache):
        if not containsKey(token) and size >= maxTrackedInstruments:
            throw IllegalStateException("Deduplication state capacity reached")
        tokenSignatureCache.put(token, signature)
```

### Thread-safety

- `ConcurrentHashMap` gives lock-free, thread-safe reads/writes to individual slots.
- The `synchronized (tokenSignatureCache)` block only guards the *first-insert-for-a-new-token*
  path (size-check-then-put), to avoid a race where two new tokens could both pass a size check
  and jointly exceed `maxTrackedInstruments`.
- In practice, callers (`MarketDataQualityValidatorImpl`) also hold a per-token stripe lock
  (`tokenLocks[hash(token) % 1024]`) around `isDuplicate`/`recordAccepted` for the *same* token, so
  within the validator the dedup check is effectively single-threaded per instrument; the
  deduplicator's own locking exists for safety when used independently of that caller.

### What counts as a "duplicate"

Because the signature only includes `lastPrice`, `totalVolume`, `openInterest`, and
`exchangeTimestamp`, a retransmitted tick with an **identical** payload on those four fields is
flagged `DUPLICATE_TICK_PAYLOAD` with `ValidationSeverity.INFO`, even if, e.g., `systemIngressTimestamp`
differs (ingress time is not part of the signature). This matches the rule comment: "Identical
payload retransmitted by broker."

## 3. Out-of-order / late data handling

**Scope note (explicit, per the task's instruction not to invent a generic watermarking
mechanism):** Service 1 implements two independent, narrower mechanisms — a **tick-level ordering
guard** inside the quality validator, and a **candle-bucket-level late-tick correction** mechanism
in the candle aggregation module. There is **no generic event-time streaming watermark** (e.g. no
Flink-style watermark operator, no bounded-out-of-orderness window) anywhere in the Service 1 Java
codebase; `grep` for "watermark" in `src\main` only surfaces `CandleWatermarkScheduler` (a
wall-clock cron sweep, see below) and unrelated SQL migration/comment hits.

### 3a. Tick-level ordering guard (`MarketDataQualityValidatorImpl.isOutOfOrder`)

Per accepted instrument, `TickSanityState` (`src\main\java\com\marketdata\quality\model\TickSanityState.java`)
tracks:
- `lastIngressTimestamp` — ingress clock time of the last **accepted** tick.
- `lastReliableExchangeTimestamp` — the exchange timestamp of the last accepted tick, but
  **only updated when that tick's `TimestampSource` was `EXCHANGE_WIRE`** (see `TickSanityState.next(...)`:
  `source == EXCHANGE_WIRE && newTimestamp != null ? newTimestamp : this.lastReliableExchangeTimestamp`).
  A tick normalized via `INGRESS_FALLBACK`, `CLAMPED_SKEW`, or `MISSING` therefore never corrupts
  this "reliable" watermark.

`isOutOfOrder(tick, previous)` rejects a tick (`OUT_OF_ORDER_TICK`, `CRITICAL`) if **either**:
1. `previous.lastIngressTimestamp != null` and `tick.systemIngressTimestamp` is strictly before it, or
2. `tick.timestampSource == EXCHANGE_WIRE` and both exchange timestamps are non-null and the new
   tick's `exchangeTimestamp` is strictly before `previous.lastReliableExchangeTimestamp`.

```pseudo
function isOutOfOrder(tick, previous):
    if previous == null: return false
    if previous.lastIngressTimestamp != null and tick.ingressTimestamp < previous.lastIngressTimestamp:
        return true
    if tick.timestampSource == EXCHANGE_WIRE
       and tick.exchangeTimestamp != null and previous.lastReliableExchangeTimestamp != null
       and tick.exchangeTimestamp < previous.lastReliableExchangeTimestamp:
        return true
    return false
```

This runs *before* the per-rule loop and *before* the anomaly/spike check, and only compares
against the **last accepted** state for that instrument (not a buffered/windowed set of recent
ticks) — a rejected/out-of-order tick never updates `TickSanityState` (see
`updateState(...)`, only called on the non-critical path), so repeated late ticks are each
independently rejected against the same, unmoving baseline.

### 3b. Candle-bucket-level late-tick handling (separate from the tick validator)

This is a **distinct** mechanism in the candle aggregation module, not part of
`MarketDataQualityValidatorImpl`:

- `InMemoryCandleAggregator.processTick(tick)` computes `bucketStart` from the tick's event time
  (`exchangeTimestamp`, falling back to `systemIngressTimestamp`) via `TimeFrameBucketResolver`,
  and compares it to `currentMinuteFloor = bucketResolver.resolveFloorBucket(clock.instant(), ONE_MINUTE)`.
  - If no in-memory bucket exists for that key **and** `bucketStart` is before the current minute
    floor, or if the bucket exists but `MutableCandleBucket.tryUpdateWithTick(...)` returns `false`
    (bucket already `closed`), the tick is routed to `LateTickHandler.handleLateArrivingTick(tick, key)`
    instead of being folded into an in-memory bucket.
- **`CandleWatermarkScheduler`** (`src\main\java\com\marketdata\candle\scheduler\CandleWatermarkScheduler.java`)
  is a `@Scheduled(cron = "1 * 9-15 * * MON-FRI", zone = "Asia/Kolkata")` job — i.e. a **wall-clock
  cron sweep**, not an event-time watermark driven by observed tick timestamps. Once a minute, it
  computes `currentFloor` from `clock.instant()` and calls
  `candleAggregator.finalizeClosedBuckets(currentFloor, ONE_MINUTE)`, which seals/persists/evicts
  any in-memory bucket whose `bucketEndTime <= currentFloor`, regardless of whether more ticks for
  that bucket might still be in flight.
- **`CandleCorrectionEngine implements LateTickHandler`**
  (`src\main\java\com\marketdata\candle\correction\CandleCorrectionEngine.java`) is what actually
  handles a tick that arrives for an already-closed/evicted bucket: it loads the **already-persisted**
  candle, recomputes `high`/`low` (taking the late tick's price into account; `close` is left
  unchanged "unless the late tick had later nanos" per the code comment, though no nanos-based
  close-replacement logic is implemented in this method), re-validates the corrected OHLC via
  `CandleIntegrityValidator.validateOrThrow`, persists the correction with an incrementing
  `correctionSequence`, records a `CandleCorrectionRecord`, inserts a transactional outbox row, and
  publishes a correction event after commit.

**Net scope statement:** out-of-order handling that *rejects/quarantines* data happens only at the
raw-tick level (`OUT_OF_ORDER_TICK`); out-of-order handling that *corrects already-finalized
output* happens only at the one-minute candle-bucket level (`CandleCorrectionEngine`). There is no
intermediate per-instrument reordering buffer, and no configurable "allowed lateness" duration —
latance tolerance is implicitly whatever elapses before the next cron sweep finalizes the bucket.

## 4. Data quality validation rules

All `QualityViolationType` enum values
(`src\main\java\com\marketdata\quality\model\QualityViolationType.java`), what triggers each, and
where:

| `QualityViolationType` | Triggered by | What it checks | Severity | Outcome |
|---|---|---|---|---|
| `INSTRUMENT_IDENTITY_UNAVAILABLE` | `MarketDataQualityValidatorImpl.reject(...)` (identity resolution) | Instrument is null, token mismatch, null `versionId`, inactive, or blank exchange/segment/tradingSymbol | CRITICAL | Quarantine |
| `INSTRUMENT_IDENTITY_CHANGED` | same | A previously-accepted token is now bound to a different `Identity` (exchange/segment/symbol/type) | CRITICAL | Quarantine |
| `QUALITY_STATE_CAPACITY_EXCEEDED` | same (`admission` `Semaphore`) | Per-instrument state table has reached `marketdata.quality.max-tracked-instruments` and this is a brand-new token | CRITICAL | Quarantine |
| `DUPLICATE_TICK_PAYLOAD` | `MemoryBoundedTickDeduplicator` via `validateLocked` | Identical (price, volume, OI, exchange-timestamp) signature as the last accepted tick for this token | INFO | Quarantine (published to DLQ per R12 fix; `metrics.recordDuplicateDropped()`) |
| `OUT_OF_ORDER_TICK` | `MarketDataQualityValidatorImpl.isOutOfOrder` | Ingress time before last accepted ingress time, OR exchange-wire time before last *reliable* accepted exchange time | CRITICAL | Quarantine |
| `ZERO_OR_NEGATIVE_PRICE` | `PriceBoundsRule` (order 1) | `lastPrice == null` or `<= 0` | CRITICAL | Quarantine |
| `PRICE_OUT_OF_CIRCUIT_BOUNDS` | `PriceBoundsRule` | `lastPrice > 10,000,000` (hard ceiling, "1 Crore per share") | CRITICAL | Quarantine |
| `CROSSED_MARKET_DEPTH` | `SpreadIntegrityRule` (order 2) | `|lastPrice - averagePrice| > 50% of averagePrice` (only checked when `averagePrice > 0`); despite the name, this is an LTP-vs-day-average-price divergence check, *not* a bid/ask crossed-book check (see `MarketDepthIntegrityRule` for that) | WARNING | Tick still passes (`warning()`), not quarantined |
| `NEGATIVE_VOLUME_DELTA` | `MonotonicVolumeRule` (order 3) | `tick.totalVolume < previousState.totalVolume` (only checked once a non-zero previous volume baseline exists) | CRITICAL | Quarantine |
| `FUTURE_EXCHANGE_TIMESTAMP` | `TimestampFreshnessRule` (order 4) | `exchangeTimestamp > now + maxAllowedFutureDrift` (default 1500 ms, `marketdata.quality.max-future-drift-ms`) | WARNING | Tick still passes |
| `STALE_EXCHANGE_TIMESTAMP` | `TimestampFreshnessRule` | `exchangeTimestamp < now - maxAllowedStaleness` (default 10,000 ms, `marketdata.quality.max-staleness-ms`) | WARNING | Tick still passes |
| `NEGATIVE_OPEN_INTEREST` | `OpenInterestSanityRule` (order 5) | `openInterest != null && < 0`, checked unconditionally (even with no prior state) | CRITICAL | Quarantine |
| `ANOMALOUS_OI_COLLAPSE` | `OpenInterestSanityRule` | Previous OI `> 100,000` and current OI `== 0` | WARNING | Tick still passes |
| `CROSSED_OR_LOCKED_ORDER_BOOK` | `MarketDepthIntegrityRule` (order 6) | Best bid `>=` best ask, using the first depth level on each side with `quantity > 0`; skipped if depth is absent or either side is fully empty/non-positive | CRITICAL | Quarantine |
| `ABNORMAL_PRICE_SPIKE` | `SpikeFilter implements AnomalyDetector` (run after all `QualityRule`s, only if none were critical) | `|currentPrice - lastAcceptedPrice| / lastAcceptedPrice * 100 > maxAllowedSingleTickJumpPercent` (default 15.0%); see §6 for the sustained-move confirmation logic that lets a genuine new price level eventually pass | CRITICAL | Quarantine (unless/until confirmed as a sustained move, see §6) |
| `CORRUPT_DEPTH_QUANTITY` | **None** — declared in the enum but not referenced by any production rule, rule evaluator, or validator in `src\main` (confirmed via repo-wide `grep`); only the enum declaration exists | n/a | n/a | **Unused/reserved value — flagged as a gap, see §7** |

Rules are ordered by `QualityRule.getOrder()` (ascending) and evaluated in that order inside a
single loop that **stops at the first `CRITICAL` violation**; non-critical (`WARNING`/`INFO`)
violations accumulate into the result's `violations` list regardless, and a tick with only
non-critical violations is still returned as `valid()`-equivalent (`QualityCheckResult.warning(...)`,
`isValid() == true`) and is **not** sent to quarantine/DLQ.

`ValidationSeverity` (`src\main\java\com\marketdata\quality\model\ValidationSeverity.java`) has
exactly three levels: `INFO` (minor observation), `WARNING` (tick allowed, audit-flagged), and
`CRITICAL` (hard drop to DLQ) — this is a closed severity model; there is no "drop silently without
auditing" path for critical issues.

A separate, unrelated concept worth distinguishing: `InstrumentDataQualityEvaluator`
(`src\main\java\com\marketdata\subscription\selection\InstrumentDataQualityEvaluator.java`)
evaluates *liquidity observation freshness* (`FRESH_FULL` / `FRESH_WITHOUT_DEPTH` / `STALE_OBSERVATION`
/ `OBSERVATION_IN_FUTURE` / `NO_OBSERVATION` / `OBSERVATION_TIME_MISSING`) for **subscription
selection** (deciding which instruments to subscribe to), not for per-tick quality validation of
the live ingestion pipeline described above. It does not use `QualityViolationType` or the
quarantine/DLQ path at all.

## 5. Quarantine / DLQ handling

### Envelope shape

`QuarantineEnvelope` (`src\main\java\com\marketdata\quality\model\QuarantineEnvelope.java`) is a
record with:

```java
public record QuarantineEnvelope(
        UUID quarantineId,
        long instrumentToken,
        Instant quarantinedAt,
        NormalizedTick rejectedTick,
        List<QualityViolationRecord> violations,
        String pipelineSource,
        String provider,
        String canonicalInstrumentId,
        int retryCount,
        Instant firstFailureAt,
        Instant lastFailureAt
)
```

- `QuarantineEnvelope.create(...)` is the "back-compat" factory used for the first-time creation
  of an envelope (always `retryCount = 0`, `firstFailureAt`/`lastFailureAt = null`).
- `withRecordedFailure(Instant)` returns a copy with `retryCount + 1` and `firstFailureAt`/`lastFailureAt`
  populated — but, per the class Javadoc, this is **only invoked when the Kafka DLQ publish itself
  fails** (i.e. it tracks failures to deliver the quarantine record to the DLQ topic, not failures
  of the original tick validation).
- `QualityViolationRecord` fields: `violationType`, `severity`, `ruleName`, `description`,
  `observedValue`, `thresholdValue`.

### Publish path (`KafkaDlqQuarantineHandler implements QuarantineHandler`)

```pseudo
function handleQuarantine(tick, violations, pipelineSource):
    provider    = liveProvider.current()
    canonicalId = canonicalIdResolver.resolve(provider, tick.instrumentToken) or null
    envelope    = QuarantineEnvelope.create(randomUUID(), tick.instrumentToken, now(), tick,
                                             violations, pipelineSource, provider.name, canonicalId)
    metadata    = EventMetadata(..., EventType.QUALITY_QUARANTINE, ...)
    partitionKey = PartitionKeyResolver.resolve(metadata, metrics)
    if any violation.severity == CRITICAL:
        logQuarantineSample(tick, firstCriticalViolation)   // rate-limited, 1/min per violation type
    record = ProducerRecord(dlqTopic, partitionKey, envelope)
    kafkaTemplate.send(record).whenComplete { result, ex ->
        if ex != null:
            log.error("Failed to emit quarantined tick to Kafka DLQ ...")
            failedEnvelope = envelope.withRecordedFailure(now())
            try: diskSpooler.spoolToFile(MarketEventEnvelope(metadata, failedEnvelope))
            catch SpoolWriteException:
                metrics.recordSpoolWriteFailure()
                log.error("CRITICAL: Quarantined tick LOST ...")   // no remaining durability path
    }
```

- The Kafka send is **asynchronous and non-blocking**; `handleQuarantine` returns before the send
  completes.
- `dlqTopic` is `KafkaTopicProperties.qualityDlq()` (a distinct topic from the main publishing
  pipeline's DLQ, see below).
- `logQuarantineSample` is rate-limited to once per `QualityViolationType` per 60 seconds
  (`AtomicLongArray lastReasonLogMillis`, indexed by `violationType.ordinal()`), so it does not log
  every single quarantined tick under sustained bad data.
- On Kafka publish failure, the handler falls back to `FallbackDiskSpooler.spoolToFile(...)`
  (disk-based last resort). If **that** also fails (`SpoolWriteException`), the tick has no
  remaining durability path: `metrics.recordSpoolWriteFailure()` is incremented and a `CRITICAL`
  log line is emitted — this is the only outcome in a double-failure scenario; the code explicitly
  comments that this must never be silently swallowed.

### Related DLQ paths outside the quality validator

- **`PublishingDlqHandler`** (`src\main\java\com\marketdata\publishing\dlq\PublishingDlqHandler.java`)
  is a *separate* DLQ path used by the market-event **publishing** pipeline (not quality
  validation): `routeToFallback(envelope, failureReason)` logs a warning and spools the envelope via
  the same `FallbackDiskSpooler`; if the spool write also fails, it records the failure metric,
  logs `CRITICAL: Event LOST`, and **re-throws** the `SpoolWriteException` (unlike
  `KafkaDlqQuarantineHandler`, which only logs and swallows it inside an async callback with no
  caller to propagate to).
- **`PayloadValidator`** (`src\main\java\com\marketdata\publishing\schema\PayloadValidator.java`) is
  a one-method interface (`validateOrThrow(MarketEventEnvelope<T>)`) for schema validation on the
  publishing side; it is unrelated to `QualityViolationType`/tick quality and its implementation
  was not in scope for this document's required reading list.
- **`flink-datalake` module** (downstream archival job, not part of Service 1's live ingestion
  process): `ArchiveRecordValidator.validate(ArchiveCandleRecord)` independently re-validates
  schema version, canonical IDs, OHLC invariants, volume/open-interest sign, and required
  traceability fields before Parquet/Iceberg writes; records that fail become a `DlqEvent`
  (`rawPayload`, `failureReason`, `failedAt`, `sourceTopic`, `sourcePartition`, `sourceOffset`),
  serialized by `DlqEventSerializationSchema` to a dead-letter Kafka topic, keyed by
  `sourceTopic-sourcePartition` to keep related failures ordered for triage. This is a distinct,
  downstream re-validation layer, not the same component as `KafkaDlqQuarantineHandler`.

### Retry / replay mechanism

- There is **no automatic retry-with-backoff** for the initial Kafka DLQ publish itself — a single
  `kafkaTemplate.send(...)` attempt is made; failure goes straight to disk spooling, not a retry
  loop.
- The `QuarantineEnvelope` Javadoc explicitly documents a **known gap**: `SpoolReplayEngine`
  (package `com.marketdata.recovery.replay`, not in this document's required reading list, so its
  implementation is not further described here) does **not currently increment**
  `retryCount`/`lastFailureAt` on each failed replay attempt of an already-spooled quarantine
  record — this is called out in the source as explicit follow-up work, not implemented
  functionality.

## 6. Worked examples

### Example A — Duplicate tick drop and DLQ publication (from test fixture)

**Source:** `src\test\java\com\marketdata\quality\validator\MarketDataQualityStateConcurrencyTest.java`,
method `duplicateTickIsPublishedToQuarantineDlq` (and, for the equal-payload acceptance pattern,
`acceptsIncreasingAndEqualVolumesButDropsAnExactAcceptedDuplicate`).

Using the test's `tick(volume, second)` helper (`instrumentToken=501`, fixed price `BigDecimal.TEN`,
`exchangeTimestamp == systemIngressTimestamp == BASE.plusSeconds(second)`, `BASE = 2026-11-12T04:00:00Z`,
`TimestampSource.EXCHANGE_WIRE`):

1. `validate(tick(volume=0, second=0), "test")` → accepted (`isValid() == true`); deduplicator now
   holds signature for token 501 built from `(price=10, totalVolume=0, openInterest=null, exchangeTimestamp=BASE)`.
2. `validate(tick(volume=0, second=0), "test")` again, **identical** payload → `isDuplicate` returns
   `true` (same signature) → result `isValid() == false`,
   `violations().get(0).violationType() == DUPLICATE_TICK_PAYLOAD`,
   `quarantineHandler.handleQuarantine(tick, violations, "test")` is verified to have been called
   (the duplicate branch is included in the DLQ publish per the "R12 fix" comment in
   `MarketDataQualityValidatorImpl`).
3. A subsequent tick with a strictly increasing volume (e.g. `volume=1`) at a later timestamp is
   accepted normally — only the exact repeated payload was dropped.

### Example B — Out-of-order exchange timestamp quarantined, accepted state preserved (from test fixture)

**Source:** same file, method `quarantinesOlderExchangeObservationAndRetainsAcceptedState`.

1. `validate(tick(volume=100, second=2), "test")` → accepted; `TickSanityState.lastReliableExchangeTimestamp = BASE+2s`.
2. A tick for the same token (`501`) with `ingressTimestamp = BASE+3s` but
   `exchangeTimestamp = BASE+1s` (i.e. exchange time regresses even though ingress time is later) is
   submitted via the test's `observation(token=501, volume=200, ingress=BASE+3s, exchange=BASE+1s, EXCHANGE_WIRE)`
   helper → rejected with `violationType() == OUT_OF_ORDER_TICK` (because `exchangeTimestamp (BASE+1s)
   < lastReliableExchangeTimestamp (BASE+2s)` for an `EXCHANGE_WIRE`-sourced tick).
3. The next tick, `volume=101` at `second=4`, is accepted normally — the rejected tick did not
   corrupt the baseline, confirming `updateState(...)` is only called on acceptance.

### Example C — Illustrative example: sustained price move breaking a quarantine deadlock

**Source:** `src\test\java\com\marketdata\quality\anomaly\SpikeFilterTest.java`,
method `sustainedGenuinePriceMoveIsAcceptedAfterConfirmationStreakAndStopsTheQuarantineDeadlock`
(the test's docstring states this reproduces a **real reconciliation finding**: "60 consecutive
ABNORMAL_PRICE_SPIKE quarantines for one illiquid option instrument, all comparing against the
exact same ~35-minute-stale accepted baseline" — cited verbatim from the test's class Javadoc; the
specific 60-quarantine incident itself is reported in the test comment, not independently verified
here).

With `maxAllowedSingleTickJumpPercent = 15.0`, `sustainedMoveConfirmationTicks = 3`, and an accepted
baseline price of `90.85`:

| Tick price | `jumpVsAcceptedBaseline` | Result |
|---|---|---|
| 107.40 | `|107.40-90.85|/90.85*100 ≈ 18.22%` (> 15%) | Quarantined (`ABNORMAL_PRICE_SPIKE`), streak = 1 |
| 107.00 | agrees with pending (`|107.00-107.40|/107.40*100 ≈ 0.37%` ≤ 15%) | Still quarantined, streak = 2 (< 3) |
| 107.45 | agrees with pending again | **Accepted** (streak reaches 3 == confirmation threshold); baseline can now advance to ~107.45 |

This demonstrates that `SpikeFilter` does not reject a genuine, self-consistent new price level
forever — it requires `sustainedMoveConfirmationTicks` consecutive ticks that agree with each other
(within the same jump threshold) before accepting the new level, while an isolated bad print that
reverts toward the old baseline (see `isolatedSingleTickSpikeThatRevertsIsAlwaysRejected` in the
same test) is rejected and never starts a confirmation streak that corrupts the baseline.

## 7. Known issues / gaps

- **Memory-bounded dedup has no time window or eviction, only a hard cap.** `MemoryBoundedTickDeduplicator`
  tracks exactly one "last signature" per instrument token, with no recency window across multiple
  payload generations — a retransmission of a payload *older* than the immediately preceding one
  for that token would not be detected as a duplicate (only exact repeats of the most recent
  signature are caught). Additionally, once `maxTrackedInstruments` distinct tokens have been seen,
  *new* tokens cannot be dedup-tracked at all (`IllegalStateException`) until an explicit `clear()`
  — there is no LRU/TTL eviction of inactive tokens to make room for new ones.
- **No generic event-time streaming watermark.** As documented in §3, out-of-order handling exists
  only as (a) a last-accepted-state comparison at the tick level, and (b) a wall-clock cron sweep
  plus post-hoc candle correction at the one-minute bucket level. There is no configurable
  "allowed lateness" duration, no buffering/reordering window, and no mechanism that waits for
  slow-but-in-order sources before finalizing a bucket — a bucket is sealed strictly by wall-clock
  time (`CandleWatermarkScheduler`'s cron), independent of whether all ticks for that bucket have
  actually arrived.
- **`CROSSED_MARKET_DEPTH` is a misleading name.** Despite the enum name suggesting an order-book
  depth check, `SpreadIntegrityRule` actually implements an LTP-vs-average-price divergence check;
  the genuine bid/ask crossed-or-locked-book check is a separate, more recently added type,
  `CROSSED_OR_LOCKED_ORDER_BOOK` (`MarketDepthIntegrityRule`). The source code itself flags this
  naming overlap in `MarketDepthIntegrityRule`'s Javadoc ("R13 fix... `CROSSED_MARKET_DEPTH`... is a
  pre-existing, differently-named LTP-vs-ATP divergence check and is left untouched").
- **`CORRUPT_DEPTH_QUANTITY` is declared but unused.** A repo-wide search found no `QualityRule`,
  validator, or anomaly detector in `src\main` that ever produces this `QualityViolationType` — it
  exists only as an enum constant. Any dashboard/alert built against this violation type would never
  fire from current production code.
- **DLQ replay does not track retry metadata on repeated failures.** Per `QuarantineEnvelope`'s own
  Javadoc, `SpoolReplayEngine` does not increment `retryCount`/`lastFailureAt` when a replay of an
  already-spooled quarantine record fails again; this is explicitly called out in the source as
    known, not-yet-implemented follow-up work, not something silently claimed as done.
- **Duplicate detection and out-of-order detection are both scoped per raw ticker (`instrumentToken`)
  state held in-memory (`ConcurrentHashMap`) inside a single service instance.** Nothing in the
  inspected files indicates this state is externally persisted or shared across service instances/restarts;
  a restart or multi-instance deployment would reset both the dedup cache and the ordering baseline
  (not independently verified beyond what these files show — flagged as an area to confirm against
  deployment topology, not asserted as fact here).

## 8. Source files inspected

- `src\main\java\com\marketdata\quality\deduplication\TickDeduplicator.java`
- `src\main\java\com\marketdata\quality\deduplication\MemoryBoundedTickDeduplicator.java`
- `src\main\java\com\marketdata\quality\metrics\QualityMetricsRecorder.java`
- `src\main\java\com\marketdata\quality\metrics\MicrometerQualityMetrics.java`
- `src\main\java\com\marketdata\quality\model\QualityCheckResult.java`
- `src\main\java\com\marketdata\quality\model\QualityViolationRecord.java`
- `src\main\java\com\marketdata\quality\model\QualityViolationType.java`
- `src\main\java\com\marketdata\quality\model\QuarantineEnvelope.java`
- `src\main\java\com\marketdata\quality\model\ValidationSeverity.java`
- `src\main\java\com\marketdata\quality\model\TickSanityState.java`
- `src\main\java\com\marketdata\quality\quarantine\KafkaDlqQuarantineHandler.java`
- `src\main\java\com\marketdata\quality\quarantine\QuarantineHandler.java`
- `src\main\java\com\marketdata\quality\rule\QualityRule.java`
- `src\main\java\com\marketdata\quality\rule\TimestampFreshnessRule.java`
- `src\main\java\com\marketdata\quality\rule\SpreadIntegrityRule.java`
- `src\main\java\com\marketdata\quality\rule\PriceBoundsRule.java`
- `src\main\java\com\marketdata\quality\rule\OpenInterestSanityRule.java`
- `src\main\java\com\marketdata\quality\rule\MonotonicVolumeRule.java`
- `src\main\java\com\marketdata\quality\rule\MarketDepthIntegrityRule.java`
- `src\main\java\com\marketdata\quality\anomaly\AnomalyDetector.java`
- `src\main\java\com\marketdata\quality\anomaly\SpikeFilter.java`
- `src\main\java\com\marketdata\quality\anomaly\PriceVelocityTracker.java`
- `src\main\java\com\marketdata\quality\validator\MarketDataQualityValidator.java`
- `src\main\java\com\marketdata\quality\validator\MarketDataQualityValidatorImpl.java`
- `src\main\java\com\marketdata\subscription\selection\InstrumentDataQualityEvaluator.java`
- `src\main\java\com\marketdata\publishing\dlq\PublishingDlqHandler.java`
- `src\main\java\com\marketdata\publishing\schema\PayloadValidator.java`
- `src\main\java\com\marketdata\candle\validator\CandleIntegrityValidator.java`
- `src\main\java\com\marketdata\candle\validator\DefaultCandleIntegrityValidator.java`
- `src\main\java\com\marketdata\candle\scheduler\CandleWatermarkScheduler.java`
- `src\main\java\com\marketdata\candle\aggregator\CandleAggregator.java`
- `src\main\java\com\marketdata\candle\aggregator\InMemoryCandleAggregator.java`
- `src\main\java\com\marketdata\candle\correction\LateTickHandler.java`
- `src\main\java\com\marketdata\candle\correction\CandleCorrectionEngine.java`
- `src\main\java\com\marketdata\candle\model\MutableCandleBucket.java` (partial: `tryUpdateWithTick` method)
- `src\main\java\com\marketdata\normalization\model\TimestampSource.java`
- `src\main\java\com\marketdata\common\utils\ValidationUtils.java`
- `flink-datalake\src\main\java\com\marketdata\datalake\model\ArchiveRecordValidator.java`
- `flink-datalake\src\main\java\com\marketdata\datalake\model\DlqEvent.java`
- `flink-datalake\src\main\java\com\marketdata\datalake\serde\DlqEventSerializationSchema.java`
- `src\test\java\com\marketdata\quality\validator\MarketDataQualityValidatorPartialQuoteTest.java`
- `src\test\java\com\marketdata\quality\validator\MarketDataQualityStateConcurrencyTest.java`
- `src\test\java\com\marketdata\quality\quarantine\KafkaDlqQuarantineHandlerTest.java`
- `src\test\java\com\marketdata\quality\rule\OpenInterestSanityRuleTest.java`
- `src\test\java\com\marketdata\quality\rule\MarketDepthIntegrityRuleTest.java` (discovered via glob; name only, used to confirm existence of a dedicated depth-integrity test)
- `src\test\java\com\marketdata\quality\anomaly\SpikeFilterTest.java`

Additional files located via `grep`/`glob` to confirm scope/negative findings (no out-of-order,
late-data, or `CORRUPT_DEPTH_QUANTITY` logic found beyond what is documented above):
repo-wide `grep` for `CORRUPT_DEPTH_QUANTITY`, `ABNORMAL_PRICE_SPIKE`, and
`out-of-order|out of order|late event|late data|watermark|Watermark` across `src\main` and `src\test`.
