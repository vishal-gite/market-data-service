# S1 Data Dictionary (ground-truth, as implemented)

This document describes fields that exist in the current codebase's canonical models.
It does not describe the full exhaustive field list requested by Part 4 of the mandate
(event IDs, per-field provenance, per-source completeness masks, etc.) — those
additional metadata fields are **NOT IMPLEMENTED** on the current `NormalizedTick` /
`CandleBar` models and are listed as gaps at the end of this document.

## 1. `NormalizedTick` (`common.models.NormalizedTick`)

| Field | Type | Notes |
|---|---|---|
| `instrumentToken` | `long` | Broker (Kite) instrument token — **not** the canonical cross-broker instrument ID described in the mandate's Part 3-C; there is no separate `canonicalInstrumentId` field on this record today |
| `systemIngressTimestamp` | `Instant` | Local wall-clock receive time; required, non-null |
| `lastPrice` | `BigDecimal` | Required, non-null; precision as supplied by Kite decoder |
| `lastTradedQuantity` | `Integer` | Nullable |
| `totalVolume` | `Long` | Cumulative day volume, nullable |
| `averagePrice` | `BigDecimal` | Nullable |
| `openInterest` | `Long` | Nullable (absent for non-F&O instruments) |
| `oiDayHigh` | `Long` | Nullable |
| `oiDayLow` | `Long` | Nullable |
| `exchangeTimestamp` | `Instant` | Nullable — see `timestampSource` for whether this is a genuine exchange timestamp or a fallback |
| `timestampSource` | `TimestampSource` (enum) | Explicitly distinguishes timestamp provenance — this is the one place the codebase already implements the mandate's "never conflate timestamp semantics" requirement |
| `marketDepth` | `OrderBookDepth` | Nullable (LTP-mode ticks carry no depth) |
| `totalBuyQuantity` | `Integer` | Nullable |
| `totalSellQuantity` | `Integer` | Nullable |

**Gap vs. mandate:** no `eventId`, `provider`, `instrumentMasterVersion`, `sequenceNumber`,
`schemaVersion`, `packetChecksum`, or `rawPacketReference` fields exist on this model.
Event identity/dedup is handled elsewhere in the pipeline (quality/dedup layer), not as
first-class fields on the tick record itself — **PARTIALLY IMPLEMENTED** relative to
Part 4 Section 1's "Event and source identity" field list.

## 2. `OrderBookDepth` / `DepthEntry` (`common.models`)

| Field | Type | Notes |
|---|---|---|
| `bids` / `asks` | `DepthEntry[5]` | **Hard-capped at 5 levels** (constructor throws `IllegalArgumentException` above 5) — matches Kite's 5-level full-mode packets; `OrderBookDepth.empty()` fills all 5 slots with `DepthEntry.EMPTY` rather than a variable-length "levels actually supplied" count |
| `DepthEntry.quantity` | `int` | |
| `DepthEntry.price` | `BigDecimal` | |
| `DepthEntry.orderCount` | `int` | |

**Gap vs. mandate:** Part 4 Section 4 requires "do not assume five levels when only one
or zero levels are available" and a "number of levels actually supplied" field. The
current `OrderBookDepth.empty()` always materializes 5 zero-filled entries rather than
expressing "0 levels supplied" distinctly from "5 levels, all empty/locked." This is a
real, identified gap — **NOT IMPLEMENTED** — and would need to be fixed before
onboarding a broker (e.g. Dhan, which separately offers 20/200-level depth) whose depth
granularity differs from Kite's fixed 5.

## 3. `QuoteSnapshot` (`common.models.QuoteSnapshot`)

| Field | Type | Notes |
|---|---|---|
| `instrumentToken` | `long` | |
| `lastPrice` | `BigDecimal` | |
| `changePercent` | `BigDecimal` | |
| `volume` | `Long` | |
| `openInterest` | `Long` | |
| `highPrice` / `lowPrice` / `openPrice` / `closePrice` | `BigDecimal` | Day OHLC |
| `lastUpdated` | `Instant` | |

No upper/lower circuit, previous close, previous OI, or 52-week high/low fields exist on
this model — **NOT IMPLEMENTED** relative to Part 4 Section 3's full trade/quote field
list.

## 4. `CandleBar` (`candle.model.CandleBar`)

| Field | Type | Notes |
|---|---|---|
| `instrumentToken` | `long` | |
| `bucketStartTime` / `bucketEndTime` | `Instant` | |
| `timeFrame` | `TimeFrame` (enum) | 1m / 5m / 15m |
| `open` / `high` / `low` / `close` | `BigDecimal` | |
| `volume` | `long` | |
| `openInterest` | `Long` | Nullable |
| `tickCount` | `int` | Source event count — matches mandate's "source event count" requirement |
| `isClosed` | `boolean` | Completeness flag |
| `isSynthetic` | `boolean` | True for `createSyntheticGap` bars — **this is an explicit, auditable synthetic-candle marker**, not a silent fabrication; satisfies "do not silently synthesize missing candles" as long as downstream consumers check this flag |
| `generatedAt` | `Instant` | |

**Gap vs. mandate:** no `correctionVersion`, `correctionReason`, `watermark`, or
`lateEventCount` fields on `CandleBar` itself — candle correction propagation
(implemented in a prior session, Priority 2/G2/X2) is carried via a separate
`CANDLE_CORRECTED` Kafka event, not as fields on this persisted bar model. Verify
`candle` package's correction-event classes directly for that schema; not duplicated
here to avoid document drift.

## 5. Known data-dictionary gaps requiring follow-up work (NOT IMPLEMENTED)

- No canonical cross-broker instrument ID field on the tick/quote/candle models — only
  the Kite-specific `instrumentToken`. This is the most significant gap relative to the
  mandate's Part 3-C identity requirements and must be closed **before** a second live
  broker is implemented (otherwise two brokers' tokens for the same contract cannot be
  reconciled on the hot-path model itself).
- No explicit "levels actually supplied" depth-completeness field.
- No per-field provenance/completeness mask as required by Part 4's quality section.
- No upper/lower circuit, previous OI, or 52-week high/low fields.

This document will need revision whenever the canonical model changes to add any of
the above.
