# Candle Aggregation: OHLCV/OI, Bucketing, Missing-Data, and Session Handling

This document describes, strictly from current source, how Service 1 (Market Data
Service) builds 1-minute candles and rolls them up into higher timeframes
(3m/5m/10m/15m/30m/1h/1d), how bucket boundaries are computed, how missing/partial
data is classified, and how the exchange trading calendar/session model is used.

## 1. Overview: two independent code paths

There are **two separate, independently-maintained implementations** that both
produce higher-timeframe candles from 1-minute candles. They do not share a
classpath and are not guaranteed to be bit-identical in every edge case (see
§7 "Known issues").

- **Path A — live/streaming** (`market-data-service` main Spring Boot module):
  `InMemoryCandleAggregator` builds 1-minute `CandleBar`s from ticks, and
  `MultiTimeFrameAggregator` listens for closed 1m bars and rolls them up into
  **5m and 15m only**, using `TimeFrameBucketResolver`'s pure epoch-floor bucketing.
  No other timeframes (3m/10m/30m/1h/1d) are produced by this path today.
- **Path B — batch/archive derivation** (`flink-datalake` module, a standalone Maven
  artifact — see `flink-datalake/pom.xml` header comment: *"Deliberately NOT a module
  of the root pom.xml reactor... three independently built artifacts that only
  communicate over Kafka at runtime - never via a shared classpath"*):
  `SessionAwareTimeframeDerivationEngine` derives **all eight** declared `TimeFrame`
  values (well, seven higher ones: 3m/5m/10m/15m/30m/1h/1d) from authoritative
  archived 1-minute candles (`ArchiveCandleRecord`), bucketed relative to an explicit
  `sessionStart`/`sessionEnd` rather than epoch/UTC midnight.
- This two-path architecture and the "no shared classpath" boundary is also recorded
  in `docs\service-1-phase5\TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §1.1/§1.3; the pom
  files confirm it still holds (root `pom.xml` has no `<modules>` reactor section at
  all, and `flink-datalake/pom.xml` is a standalone project with its own
  `groupId`/`artifactId`, not declared as a `<module>` of the root).
- `flink-datalake`'s own `TimeFrame` enum (`com.marketdata.datalake.derive.TimeFrame`)
  is a deliberate duplicate of the main project's `com.marketdata.candle.model.TimeFrame`
  for the same classpath-isolation reason, per its class Javadoc.

```mermaid
flowchart TB
    subgraph PathA["Path A: Live streaming (main Spring Boot app)"]
        Tick["NormalizedTick"] --> IMCA["InMemoryCandleAggregator.processTick()"]
        IMCA -->|"TimeFrameBucketResolver.resolveFloorBucket(ts, 1m)"| Bucket1m["MutableCandleBucket (1m)"]
        Scheduler["CandleWatermarkScheduler (cron @1s past minute, Asia/Kolkata)"] -->|"finalizeClosedBuckets(watermark, 1m)"| IMCA
        IMCA -->|"closed CandleBar(1m) event"| MTFA["MultiTimeFrameAggregator.onClosedOneMinuteBar()"]
        MTFA -->|"epoch-floor bucket for 5m/15m"| Roll5["rollingSubBars map, keyed by higher-frame bucket"]
        Roll5 -->|"all N minutes present OR boundary-closing minute arrives"| Out5["CandleBar(5m/15m), isSynthetic flag"]
    end
    subgraph PathB["Path B: Batch derivation (flink-datalake, separate Maven module)"]
        Archive["ArchiveCandleRecord (1m, from Iceberg, authoritative/deduped)"] --> SATE["SessionAwareTimeframeDerivationEngine.derive(records, targetTimeFrame, sessionStart, sessionEnd)"]
        SATE -->|"bucketIndex = floorDiv(epochSec - sessionStart, targetSeconds)"| DC["DerivedCandle, partial flag, constituentCount/expectedConstituentCount"]
    end
    PathA -. "no shared classpath; only agree where they overlap on 5m/15m" .- PathB
```

## 2. OHLCV/OI aggregation formulas

Both paths apply the **identical arithmetic rule** for combining N constituent bars
(1m bars for Path A's 5m/15m rollup; 1m `ArchiveCandleRecord`s for Path B's bucket of
any target timeframe). Only the code location differs.

| Field | Rule | Path A citation | Path B citation |
|---|---|---|---|
| Open | First constituent's `open`, in chronological order | `MultiTimeFrameAggregator.aggregateSubBars`: `BigDecimal open = firstBar.open();` | `SessionAwareTimeframeDerivationEngine.derive`: `BigDecimal open = first.getOpen();` |
| High | max of all constituents' `high` | `.stream().map(CandleBar::high).max(...)` | loop: `high = (high == null \|\| c.getHigh().compareTo(high) > 0) ? c.getHigh() : high;` |
| Low | min of all constituents' `low` | `.stream().map(CandleBar::low).min(...)` | loop: `low = (low == null \|\| c.getLow().compareTo(low) < 0) ? c.getLow() : low;` |
| Close | Last constituent's `close`, in chronological order | `BigDecimal close = lastBar.close();` | `BigDecimal close = last.getClose();` |
| Volume | **Sum** of all constituents' `volume` | `orderedBars.stream().mapToLong(CandleBar::volume).sum();` | `volume += c.getVolume();` accumulated across `ordered` |
| Open Interest (OI) | **Last** constituent's OI (never summed) | `Long latestOpenInterest = lastBar.openInterest();` | loop: `if (c.getOpenInterest() != null) { openInterest = c.getOpenInterest(); }` (overwritten each iteration, so ends on the last non-null value) |
| tickCount (Path A only) | Sum of constituents' tick counts | `orderedBars.stream().mapToInt(CandleBar::tickCount).sum();` | n/a (field does not exist on `DerivedCandle`) |

Within a single 1-minute bucket itself (`MutableCandleBucket.tryUpdateWithTick`), the
same shape applies at tick granularity: first tick's price seeds open/high/low/close;
each subsequent tick updates high (`price.compareTo(high) > 0`), low
(`price.compareTo(low) < 0`), and always overwrites close; volume is derived from the
**delta of a monotonically non-decreasing cumulative day-volume counter**
(`cumulativeDayVolume - lastDayVolume`), not a per-tick trade size, with volume
counter resets/rollovers detected (`cumulativeDayVolume < lastDayVolume`) and absorbed
by re-baselining rather than corrupting `barVolume`; OI is simply the latest
non-negative value seen (`latestOpenInterest = openInterest`).

```pseudo
// MutableCandleBucket.tryUpdateWithTick (1m bucket formation from ticks)
on tick(price, cumulativeVolume, openInterest):
  if first tick in bucket: open = high = low = close = price
  else:
    high = max(high, price)
    low  = min(low, price)
    close = price
  if cumulativeVolume present:
    if first volume observation: startingDayVolume = lastDayVolume = cumulativeVolume
    elif cumulativeVolume >= lastDayVolume: barVolume += (cumulativeVolume - lastDayVolume); lastDayVolume = cumulativeVolume
    else: // counter reset/rollover
      startingDayVolume = lastDayVolume = cumulativeVolume   // re-baseline, do not touch accumulated barVolume
  if openInterest present: latestOpenInterest = openInterest
```

## 3. Bucket calculation

### 3.1 Path A — pure epoch-floor bucketing (`TimeFrameBucketResolver`)

```java
public Instant resolveFloorBucket(Instant timestamp, TimeFrame timeFrame) {
    long epochSeconds = timestamp.getEpochSecond();
    long frameSeconds = timeFrame.getSeconds();
    long floorSeconds = (epochSeconds / frameSeconds) * frameSeconds;
    return Instant.ofEpochSecond(floorSeconds);
}
```

This is **UTC-epoch floor division**, with no awareness of IST, 09:15 session start,
or the trading calendar at all. For 1m buckets this is harmless (any 60-second-aligned
minute boundary lines up with 09:15:00 IST regardless). For 5m/15m it also happens to
align with 09:15 IST because 09:15 IST = 03:45 UTC, and `03:45` is itself exactly on a
5-minute and 15-minute epoch boundary (`03:45 = 225 minutes` since UTC midnight, evenly
divisible by both 5 and 15). `MultiTimeFrameAggregator.rollUpToHigherFrame` re-derives
`higherStart`/`higherEnd` from the 1m bar's own `bucketStartTime` using the same
`resolveFloorBucket`, groups constituent 1m bars in a `TreeMap<Instant, CandleBar>`
keyed by **exact 1m `bucketStartTime`** (so late corrections to the same minute simply
overwrite the map entry — "latest correction wins", per its own comment), and flushes
the rollup when either all expected minutes are present (`subBarsByMinute.size() >=
expectedMinutes`) **or** the 1m bar whose `bucketEndTime` equals `higherEnd` arrives
(the "boundary-closing minute").

```pseudo
// MultiTimeFrameAggregator.rollUpToHigherFrame (5m/15m only)
on closed 1m CandleBar bar1m:
  higherStart = floor(bar1m.bucketStartTime, targetFrame)      // epoch floor, e.g. 5m or 15m
  higherEnd   = higherStart + targetFrame.duration
  key = (instrumentToken, targetFrame, higherStart)
  subBars[key][bar1m.bucketStartTime] = bar1m                  // dedup by exact minute start
  if subBars[key].size >= expectedMinutes OR bar1m.bucketEndTime == higherEnd:
    emit aggregate(subBars[key]); remove subBars[key]
```

Only **3m and 10m do not evenly divide 60**, so they are not epoch-aligned with the
IST session start either way — but Path A never produces 3m/10m/30m/1h/1d at all, so
this gap is moot for Path A specifically; it matters for Path B.

### 3.2 Path B — session-anchored bucketing (`SessionAwareTimeframeDerivationEngine`)

```java
long secondsSinceSessionStart = start.getEpochSecond() - sessionStart.getEpochSecond();
long bucketIndex = Math.floorDiv(secondsSinceSessionStart, targetSeconds);
...
Instant bucketStart = sessionStart.plusSeconds(bucketIndex * targetSeconds);
Instant naturalBucketEnd = bucketStart.plusSeconds(targetSeconds);
Instant bucketEnd = naturalBucketEnd.isAfter(sessionEnd) ? sessionEnd : naturalBucketEnd;
boolean sessionCapped = bucketEnd.isBefore(naturalBucketEnd);
```

Buckets are anchored at the caller-supplied `sessionStart` (e.g. 09:15 IST), not UTC
midnight/epoch-zero, so every timeframe — including 1h and 1d, which do not evenly
divide into an epoch-floor boundary aligned with 09:15 IST — starts its first bucket
exactly at session open. The **final bucket of the session is capped** at `sessionEnd`
even if `targetSeconds` doesn't evenly divide the session length, and that capped
bucket is **always** marked `partial` (`sessionCapped || constituents.size() <
expectedMinutes`). 1-minute candles outside `[sessionStart, sessionEnd)` are dropped
(`outOfSessionDropped`) rather than aggregated. A duplicate `bucketStartTime` in the
input is treated as a caller-contract violation and throws `IllegalStateException`
(the engine assumes the caller already de-duplicated/selected the authoritative 1m
row).

```pseudo
// SessionAwareTimeframeDerivationEngine.derive (any higher timeframe, session-anchored)
for each input 1m candle c:
  if c.bucketStartTime not in [sessionStart, sessionEnd): drop (outOfSessionDropped++); continue
  bucketIndex = floorDiv(c.bucketStartTime - sessionStart, targetSeconds)
  byBucket[bucketIndex][c.bucketStartTime] = c      // duplicate bucketStartTime -> throw

for bucketIndex from min to max present index:
  bucketStart = sessionStart + bucketIndex * targetSeconds
  bucketEnd   = min(bucketStart + targetSeconds, sessionEnd)
  if byBucket[bucketIndex] is empty: missingBucketCount++; continue   // never fabricated
  expectedMinutes = max(1, minutes(bucketStart, bucketEnd))
  partial = (bucketEnd < bucketStart + targetSeconds) OR (constituentCount < expectedMinutes)
  emit DerivedCandle(..., partial, constituentCount, expectedMinutes)
```

### 3.3 1-hour bucket-boundary table (session 09:15–15:30 IST, per
`SessionAwareTimeframeDerivationEngineTest.oneHourTimeframeProducesASessionCappedPartialFinalBucketForANonEvenlyDivisibleSession`)

The test uses `SESSION_START = 2024-01-15T03:45:00Z` (09:15 IST) and
`SESSION_END = 2024-01-15T10:00:00Z` (15:30 IST), a 6h15m (375-minute) session:

| Bucket # | Start (IST) | End (IST) | Natural 1h end? | `partial` |
|---|---|---|---|---|
| 0 | 09:15 | 10:15 | yes | only if <60 constituent minutes present |
| 1 | 10:15 | 11:15 | yes | only if <60 constituent minutes present |
| 2 | 11:15 | 12:15 | yes | only if <60 constituent minutes present |
| 3 | 12:15 | 13:15 | yes | only if <60 constituent minutes present |
| 4 | 13:15 | 14:15 | yes | only if <60 constituent minutes present |
| 5 | 14:15 | 15:15 | yes | only if <60 constituent minutes present |
| 6 (final) | 15:15 | **15:30** (`sessionEnd`, capped) | **no** — `bucketEnd < bucketStart+1h` | **always `true`** (`sessionCapped`), `expectedConstituentCount = 15` |

This exactly matches the test's assertion that the final bucket is 15 minutes
(14:15 IST start is written in a since-corrected inline test comment that miscounts;
the asserted values — `bucketStartTime = SESSION_START + 6h = 15:15 IST`,
`bucketEndTime = SESSION_END = 15:30 IST`, `expectedConstituentCount == 15` — are what
the engine actually produces and are authoritative over the comment text).

## 4. Missing / partial candle handling

Both paths use an `isSynthetic`/`partial` boolean on the produced higher-timeframe
candle, but compute and interpret it slightly differently; neither path ever
fabricates a flat/filled candle for a bucket with **zero** real constituents at the
1m level feeding a higher timeframe — "missing" is either omitted (Path B) or built
from a zero-tick placeholder only at the 1m level itself (Path A, see below).

### 4.1 Path A: `isSynthetic` flag and 1m gap-filling

- `MutableCandleBucket.toImmutable`: `boolean syntheticFlag = (this.tickCount == 0);`
  — a 1-minute bucket built from zero real ticks is synthetic.
- `CandleBar.createSyntheticGap(...)` is a factory for an explicit flat/zero-volume
  placeholder 1m candle (OHLC all equal to `lastPrice`, `volume=0`, `isSynthetic=true`),
  used elsewhere (not in the files read for this document) to fill a genuinely missing
  1-minute slot so downstream consumers always see a contiguous 1m series.
- `MultiTimeFrameAggregator.aggregateSubBars`: a 5m/15m rollup is marked
  `markAsPartialOrSynthetic = !allConstituentsPresentAndReal`, where
  `allConstituentsPresentAndReal` requires **both** `uniqueBarsMap.size() ==
  expectedMinutes` **and** every expected minute slot to be non-null and
  non-synthetic (`bar == null || bar.isSynthetic()` fails the check). This is
  confirmed by `MultiTimeFrameAggregatorTest.marksFiveMinuteCandleAsSyntheticWhenConstituentOneMinuteBarIsMissing`
  (only 4 of 5 expected 1m bars arrive — minute index 3 is skipped — and the resulting
  5m bar has `isSynthetic() == true`).
- Late ticks that arrive for an already-closed/evicted bucket, or a tick whose minute
  floor is already in the past with no existing bucket, are routed to
  `LateTickHandler.handleLateArrivingTick(tick, key)` rather than silently dropped or
  silently reopening a closed bucket (`InMemoryCandleAggregator.processTick`).

### 4.2 Path B: `partial` flag, `missingBucketCount`, and provider-coverage status

- `DerivedCandle.partial` — per its own Javadoc, `true` when either the bucket is
  session-capped (last bucket of the day for a timeframe that doesn't evenly divide
  the session) **or** one or more constituent 1-minute candles inside the bucket span
  are absent.
- `DerivationResult.missingBucketCount` — count of in-session buckets with **zero**
  constituent 1-minute candles; these buckets are **not emitted at all** ("never
  fabricated" — confirmed by
  `SessionAwareTimeframeDerivationEngineTest.bucketWithZeroConstituentMinutesIsNeverFabricatedAndCountedAsMissing`,
  which shows bucket 1 of 3 entirely absent from `result.candles()` while
  `missingBucketCount == 1`).
- `DerivationResult.outOfSessionInputDropped` — count of 1-minute input candles whose
  `bucketStartTime` fell outside `[sessionStart, sessionEnd)`, dropped rather than
  aggregated (test: `candlesOutsideTheSessionWindowAreDroppedNotAggregated`).
- Separately from the derivation engine's own `partial`/`missingBucketCount`, the
  **data-availability classification** of a gap is the four-value
  `com.marketdata.historical.dataset.ConstituentAvailabilityStatus` enum:
  - `AVAILABLE` — source data exists and covers the bucket within tolerance.
  - `MISSING_RECOVERABLE` — a gap exists but the backfill engine has not yet completed
    an attempt to fill it.
  - `UNAVAILABLE_PROVIDER_LIMITATION` — the backfill engine attempted the range and the
    provider could not supply it (e.g. an expired options contract beyond provider
    retention); "never inferred — only propagated from already-recorded
    provider-limitation evidence."
  - `UNKNOWN` — coverage for this bucket has not yet been evaluated at all.

  This enum's own Javadoc states it generalizes the Phase 4.3
  `MissingDataEvaluationStatus` "never fabricate, always distinguish
  evaluated-vs-unknown" discipline to the dataset level, and cross-references
  `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` Part 3 for it. **Ambiguity flagged**: no
  source file read for this document actually wires `ConstituentAvailabilityStatus`
  values onto a `DerivedCandle`/`DerivationResult` instance — the derivation engine's
  own `partial`/`missingBucketCount` fields are a separate, simpler signal computed
  purely from constituent presence, with no field on `DerivedCandle` carrying one of
  the four `ConstituentAvailabilityStatus` values directly. Readers should not assume
  the two are automatically joined without inspecting the (not-reviewed-here) caller
  that persists `DerivationResult` output alongside dataset lineage metadata.

## 5. Market calendar / trading session handling

`MarketSessionResolver.resolveCurrentState(zonedDateTime, segment)` converts the input
timestamp to IST and returns a `MarketSessionState` as follows (verified directly from
its source):

1. `TradingDayCalculator.isTradingDay(date, segment)` — `false` if neither an
   applicable `SpecialTradingSession` exists for the date nor the weekday is a
   trading weekday (Sat/Sun excluded) nor the date is free of an applicable
   `TradingHoliday`; if not a trading day, state is `CLOSED`.
2. If a `SpecialTradingSession` applies to the segment that day, its own
   `preOpenStart`/`regularTradingStart`/`regularTradingEnd` window supersedes the
   standard schedule, yielding `CLOSED` → `PRE_OPEN` → `SPECIAL_SESSION` → `CLOSED`
   across the day.
3. Otherwise the **standard schedule** (`MarketTimingConfig.defaultNseFno()` /
   `.defaultNseEquity()`) applies:
   - NSE_FNO: pre-open 09:00–09:15, trading 09:15–15:30, post-close through 16:00.
   - NSE_EQUITY: pre-open 09:00–09:08, pre-open buffer 09:08–09:15, trading
     09:15–15:30, post-close through 16:00.
   - States returned in order: `CLOSED` → `PRE_OPEN` → `PRE_OPEN_BUFFER` (equity
     only) → `REGULAR_TRADING` → `POST_CLOSE` → `CLOSED`.

### 5.1 Special/Muhurat sessions — confirmed fixed-date approximation

`NseHolidayProvider.fetchSpecialSessions(year)` hardcodes the Muhurat session to
**November 1 of every year** (`LocalDate.of(year, 11, 1)`, 18:00 pre-open, 18:15–19:15
regular trading), unconditionally, for every `year` argument. This is a **known, fixed
approximation, not a true lunar-calendar Diwali/Muhurat date lookup** — confirmed
directly in code (there is no per-year Muhurat date table the way
`curatedVariableHolidays` provides per-year curated holiday dates). `TIMEFRAME_AND_
CORRECTION_SEMANTICS.md` §1.3's claim of a "fixed Nov-1 approximation rather than true
lunar-calendar date" is accurate and still holds in current source.

### 5.2 Holiday-data curation boundary

`NseHolidayProvider.MAX_CURATED_YEAR = 2025`. Fixed-date national holidays (Republic
Day, Independence Day, Gandhi Jayanti, Christmas) are computed for any year. Variable
lunar/festival holidays (Holi, Diwali, Eid, etc.) are only populated for years ≤ 2025
(curated for 2024 and 2025 specifically); for any later year, only the fixed national
holidays are returned and a warning is logged — the calendar is deliberately
**incomplete rather than inventing unverified future dates** for variable holidays
beyond the curated horizon.

### 5.3 Early/reduced closure — not modeled

No source file read here models an early/reduced-closure session (e.g. a
weather/outage-shortened trading day). `TradingDayCalculator`/`MarketSessionResolver`
only recognize: ordinary trading day with the standard window, a `SpecialTradingSession`
override, or a non-trading day (`CLOSED` for the whole date). There is no third state
representing a normal trading day that closed earlier than 15:30. This confirms
`TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §1.3's "no modeling of early closure" claim
still holds.

## 6. Worked example (reproduced from actual test fixtures — not synthetic)

### 6.1 Path B — 5-minute bucket, from `SessionAwareTimeframeDerivationEngineTest
.fiveMinuteBucketWithAllFiveConstituentMinutesIsCompleteWithCorrectOhlcvAndOi`

Session: `SESSION_START = 2024-01-15T03:45:00Z` (09:15 IST),
`SESSION_END = 2024-01-15T10:00:00Z` (15:30 IST). Five consecutive 1-minute
`ArchiveCandleRecord`s for instrument `NSE_FNO:NIFTY24JANFUT` starting at session open:

| Minute (IST) | Open | High | Low | Close | Volume | OI |
|---|---|---|---|---|---|---|
| 09:15 | 100 | 105 | 99 | 102 | 10 | 500 |
| 09:16 | 102 | 108 | 101 | 107 | 20 | 510 |
| 09:17 | 107 | 109 | 103 | 104 | 15 | 505 |
| 09:18 | 104 | 106 | 100 | 101 | 25 | 520 |
| 09:19 | 101 | 103 | 95 | 98 | 30 | 530 |

Deriving `TimeFrame.FIVE_MINUTE` over these five records produces exactly one bucket,
`[09:15, 09:20)` IST:

- `open = 100` (minute 09:15's open, i.e. the first constituent)
- `high = 109` (max across all five rows' highs)
- `low = 95` (min across all five rows' lows)
- `close = 98` (minute 09:19's close, i.e. the last constituent)
- `volume = 10+20+15+25+30 = 100` (sum)
- `openInterest = 530` (minute 09:19's OI — the last value, not summed)
- `partial = false` (all 5 expected minutes present), `constituentCount = 5`

### 6.2 Path B — same session, 1-hour timeframe

`SessionAwareTimeframeDerivationEngineTest
.oneHourTimeframeProducesASessionCappedPartialFinalBucketForANonEvenlyDivisibleSession`
feeds a single 1m candle at `sessionStart + 6h` (15:15 IST) and derives
`TimeFrame.ONE_HOUR`. Because the 6h15m session (09:15–15:30 IST) does not divide
evenly into 1h buckets, bucket index 6 (`[15:15, 15:30)`) is capped at `sessionEnd`
instead of its natural `[15:15, 16:15)` end, producing exactly one output candle:
`bucketStartTime = 15:15 IST`, `bucketEndTime = 15:30 IST` (session end, not the
natural 1h end), `partial = true` (session-capped), `expectedConstituentCount = 15`
(minutes), even though the single present 1-minute candle is itself a "complete"
non-synthetic bar.

### 6.3 Path A — 5-minute rollup from the live aggregator, from
`MultiTimeFrameAggregatorTest.rollsUpFiveCompleteOneMinuteBarsIntoCompleteFiveMinuteCandle`

Five consecutive closed 1m `CandleBar`s (instrument token `256265`) starting at
`2026-11-11T07:10:00Z`:

| Minute offset | Open | High | Low | Close | Volume |
|---|---|---|---|---|---|
| +0 | 100.00 | 103.00 | 99.00 | 102.00 | 10 |
| +1 | 102.00 | 103.00 | 97.00 | 98.00 | 11 |
| +2 | 98.00 | 101.50 | 97.50 | 101.00 | 12 |
| +3 | 101.00 | 103.50 | 100.50 | 103.00 | 13 |
| +4 | 103.00 | 105.00 | 102.50 | 104.00 | 14 |

`MultiTimeFrameAggregator` rolls these up into one 5m `CandleBar`:
`open = 100.00` (first), `close = 104.00` (last), `high = 105.00` (max),
`low = 97.00` (min), `volume = 10+11+12+13+14 = 60`, `tickCount = 5`,
`isSynthetic = false` (all 5 unique, non-synthetic constituent minutes present).

## 7. Known issues / gaps

1. **Epoch-floor vs. session-anchored mismatch between the two paths.** Path A
   (`TimeFrameBucketResolver`) buckets 5m/15m purely by UTC epoch floor division; Path
   B (`SessionAwareTimeframeDerivationEngine`) buckets every timeframe relative to
   `sessionStart`. For 5m/15m specifically these happen to coincide for a 09:15
   IST-anchored session (03:45 UTC is itself a multiple of both 5 and 15 minutes from
   UTC midnight), so the two paths' 5m/15m outputs are expected to agree in the
   common case — but this is a coincidence of IST's UTC offset and NSE's session start
   time, not a structural guarantee enforced by either implementation. If either the
   session start time or timeframe set changes, the two paths could silently diverge.
   `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §1.5 calls for a
   `TimeframeAggregationParityTest` using golden fixture files checked into both
   modules to guard against this; no such parity test file was found under either
   `src\test\java\com\marketdata\candle\` or
   `flink-datalake\src\test\java\com\marketdata\datalake\derive\` during this review —
   **the parity-test mandate from the design doc does not yet appear implemented**.
2. **Path A never produces 3m/10m/30m/1h/1d.** `MultiTimeFrameAggregator` only ever
   calls `rollUpToHigherFrame` for `TimeFrame.FIVE_MINUTE` and
   `TimeFrame.FIFTEEN_MINUTE`. The other five declared `TimeFrame` values are
   produced exclusively by Path B over archived data; there is no live-streaming
   equivalent for them in the files reviewed.
3. **No live session-close flush in Path A.** `MultiTimeFrameAggregator` only flushes
   a 5m/15m rollup when either all expected 1m constituents have arrived or the
   boundary-closing minute's `bucketEndTime` exactly equals `higherEnd`. If the
   trading session or a particular instrument's tick stream ends mid-bucket (e.g. the
   last 1m bar of the day does not land exactly on a 5m/15m boundary), nothing in the
   reviewed code forces that final partial bucket to be emitted — it can remain
   un-flushed in `rollingSubBars` indefinitely. This matches
   `TIMEFRAME_AND_CORRECTION_SEMANTICS.md` §1.1's "no session-close flush exists" claim,
   which still appears accurate for the live path as currently implemented, in
   contrast to Path B, which deliberately caps and always emits the final
   session-bounded bucket.
4. **Muhurat/special-session date is a fixed approximation.** Confirmed in §5.1:
   `NseHolidayProvider` hardcodes November 1 every year rather than looking up the
   true lunar Diwali date, with no per-year override table for the special session
   (unlike ordinary holidays, which do have a per-year curated table through 2025).
5. **Early/reduced exchange closures are not modeled at all** (§5.3) — consumed
   calendar data only distinguishes ordinary full-session days, explicit
   `SpecialTradingSession` days, and non-trading days.
6. **Holiday curation boundary.** Variable/lunar holiday data is only curated through
   2025 (`MAX_CURATED_YEAR`); for any later year, only fixed national holidays are
   recognized, so `TradingDayCalculator.isTradingDay` could incorrectly report `true`
   for an actual (uncurated) lunar holiday in 2026+ until the dataset is refreshed.
7. **`ConstituentAvailabilityStatus` is not visibly wired to `DerivedCandle`/
   `DerivationResult` in the reviewed source** (§4.2) — the derivation engine's
   `partial`/`missingBucketCount` are a narrower, purely constituent-presence-based
   signal; flagged as an ambiguity rather than assumed to be the same mechanism as the
   four-state provider-availability status.
8. **Volume-counter reset handling in Path A is a heuristic, not a guaranteed-safe
   reconciliation.** `MutableCandleBucket.tryUpdateWithTick` treats any
   `cumulativeDayVolume < lastDayVolume` as a counter reset/rollover and silently
   re-baselines without correcting `barVolume` already accumulated for the bucket —
   this is a plausible provider-feed-reset handling strategy but was not verified
   against a dedicated test file in this review (no `MutableCandleBucketTest` was read).

## 8. Source files inspected

- `docs\service-1-phase5\TIMEFRAME_AND_CORRECTION_SEMANTICS.md`
- `src\main\java\com\marketdata\candle\aggregator\CandleAggregator.java`
- `src\main\java\com\marketdata\candle\aggregator\InMemoryCandleAggregator.java`
- `src\main\java\com\marketdata\candle\aggregator\MultiTimeFrameAggregator.java`
- `src\main\java\com\marketdata\candle\builder\CandleBuilder.java`
- `src\main\java\com\marketdata\candle\builder\RollingCandleBuffer.java`
- `src\main\java\com\marketdata\candle\builder\TimeFrameBucketResolver.java`
- `src\main\java\com\marketdata\candle\model\CandleBar.java`
- `src\main\java\com\marketdata\candle\model\CandleKey.java`
- `src\main\java\com\marketdata\candle\model\MutableCandleBucket.java`
- `src\main\java\com\marketdata\candle\model\TimeFrame.java`
- `src\main\java\com\marketdata\candle\scheduler\CandleWatermarkScheduler.java`
- `src\main\java\com\marketdata\candle\repository\CandleRepository.java`
- `src\main\java\com\marketdata\candle\correction\LateTickHandler.java`
- `src\main\java\com\marketdata\candle\validator\CandleIntegrityValidator.java`
- `flink-datalake\src\main\java\com\marketdata\datalake\derive\DerivedCandle.java`
- `flink-datalake\src\main\java\com\marketdata\datalake\derive\SessionAwareTimeframeDerivationEngine.java`
- `flink-datalake\src\main\java\com\marketdata\datalake\derive\TimeFrame.java`
- `flink-datalake\src\main\java\com\marketdata\datalake\derive\DerivationResult.java`
- `flink-datalake\src\main\java\com\marketdata\datalake\model\ArchiveCandleRecord.java`
- `src\main\java\com\marketdata\calendar\resolver\MarketSessionResolver.java`
- `src\main\java\com\marketdata\calendar\resolver\DerivativeExpiryResolver.java`
- `src\main\java\com\marketdata\calendar\resolver\TradingDayCalculator.java`
- `src\main\java\com\marketdata\calendar\model\MarketTimingConfig.java`
- `src\main\java\com\marketdata\calendar\model\SpecialTradingSession.java`
- `src\main\java\com\marketdata\calendar\model\MarketSessionState.java`
- `src\main\java\com\marketdata\calendar\provider\NseHolidayProvider.java`
- `src\main\java\com\marketdata\historical\dataset\ConstituentAvailabilityStatus.java`
- `pom.xml` (root)
- `flink-datalake\pom.xml`
- `src\test\java\com\marketdata\candle\aggregator\MultiTimeFrameAggregatorTest.java`
- `flink-datalake\src\test\java\com\marketdata\datalake\derive\SessionAwareTimeframeDerivationEngineTest.java`
