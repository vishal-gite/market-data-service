# Field Mapping Reference — Tick & Candle Pipeline

This document traces how key fields flow from each provider's raw wire format through decoding,
normalization, the canonical in-memory model, persistence, and Kafka publication. All class/field
names are taken directly from current source.

## 1. Pipeline stages (shared across providers)

```
Provider wire format
  -> Raw packet model (per-provider decode step)
  -> Normalization (price-unit conversion, volume/OI pass-through rules, timestamp resolution)
  -> NormalizedTick (canonical live-tick model)
  -> CandleBar (canonical candle model, built by aggregation over NormalizedTick)
  -> Postgres/TimescaleDB (market_ticks / market_candles_1m)
  -> Kafka (MarketEventEnvelope<NormalizedTick|CandleBar>, topics configured in application.yml)
```

Key classes:
- Raw tick model: `RawQuotePacket` (`../../src/main/java/com/marketdata/ingestion/model/RawQuotePacket.java`) — **Kite-path only** (see §4 for why Dhan/Angel One differ).
- Normalization mapper: `DefaultTickNormalizationMapper` (`../../src/main/java/com/marketdata/normalization/mapper/DefaultTickNormalizationMapper.java`), using `PriceUnitConverter`, `VolumeAndOiNormalizer` (`../../src/main/java/com/marketdata/normalization/unit/VolumeAndOiNormalizer.java`), `TimestampNormalizer`, `DepthNormalizationMapper`.
- Canonical tick: `NormalizedTick` (`../../src/main/java/com/marketdata/common/models/NormalizedTick.java`).
- Canonical candle: `CandleBar` (`../../src/main/java/com/marketdata/candle/model/CandleBar.java`), produced by `CandleAggregator`/`CandleBuilder`.
- DB row mapper: `JdbcCandleRepository.ROW_MAPPER` (`../../src/main/java/com/marketdata/candle/repository/JdbcCandleRepository.java`) and the tick insert path (`market_ticks` table, `../../src/main/resources/db/migration/V1__initial_schema.sql`).
- Kafka envelope: `MarketEventEnvelope<T>` (`../../src/main/java/com/marketdata/publishing/model/MarketEventEnvelope.java`) wrapping `EventMetadata` (`../../src/main/java/com/marketdata/publishing/model/EventMetadata.java`) + payload (`NormalizedTick` or `CandleBar`), published by `MarketDataPublishingServiceImpl` (`../../src/main/java/com/marketdata/publishing/service/MarketDataPublishingServiceImpl.java`) to topics declared in `marketdata.topics.*` (`marketdata.ticks.normalized`, `marketdata.candles.1m`, `marketdata.candles.5m`, `marketdata.candles.15m`, `marketdata.candles.corrected`).

## 2. Field-by-field mapping

### Price (last traded price)

| Stage | Representation | Source |
|---|---|---|
| Kite raw | `lastPricePaise` (integer paise, big-endian) | `KiteBinaryPacketDecoder.parseFullPacket`/`parseQuotePacket`/`parseLtpPacket` |
| Dhan raw | **Not decoded in Java** — opaque binary forwarded to Rust sidecar | `DhanWebSocketFrameListener.handleCompleteMessage()` |
| Angel One raw | LTP field at bytes 43–51 of mode 1/2/3 packets (little-endian) | `rust/angel-decoder/src/decoder.rs` |
| Normalized | `NormalizedTick.lastPrice` (`BigDecimal`, rupee scale) | `PriceUnitConverter.toNormalizedPrice(lastPricePaise, scaleSpec)` in `DefaultTickNormalizationMapper` |
| Candle | `CandleBar.open/high/low/close` (`BigDecimal`) | Built by `CandleAggregator`/`CandleBuilder` from a stream of `NormalizedTick.lastPrice` |
| DB column | `market_ticks.last_price` (`NUMERIC(12,4)`, widened later to `NUMERIC(18,6)` by `V9`); `market_candles_1m.open_price`/`high_price`/`low_price`/`close_price` | `V1__initial_schema.sql`, `V9__persist_aggregate_order_quantities.sql` |
| Kafka field | `MarketEventEnvelope.payload.lastPrice` (tick topic) or `.open/.high/.low/.close` (candle topics) | `MarketDataPublishingServiceImpl` |

### Volume (cumulative traded volume)

| Stage | Representation | Source |
|---|---|---|
| Kite raw | `volumeTraded` (4-byte int) — **present only in Quote/Full packets, absent/zero in LTP and index packets** | `KiteBinaryPacketDecoder.parseQuotePacket`/`parseFullPacket` |
| Dhan/Angel One raw | Opaque to Java (Rust-decoded) | — |
| Normalized | `NormalizedTick.totalVolume` (`Long`, nullable) | `VolumeAndOiNormalizer.normalizeCumulativeVolume(volumeTraded, tickType)` — **returns `null` for tick types where volume is not meaningful (e.g. LTP)**, i.e. volume is a **consumed-when-available, derived-null-otherwise** field, not unconditionally present |
| Candle | `CandleBar.volume` (`long`, non-null) — aggregated tick-to-tick delta/sum, not a raw pass-through | `CandleAggregator`/`CandleBuilder` |
| DB column | `market_ticks.volume_traded` (nullable `BIGINT`); `market_candles_1m.volume` (`BIGINT NOT NULL`) | `V1__initial_schema.sql` |
| Kafka field | `.totalVolume` (tick, nullable) / `.volume` (candle, non-null) | — |

### Open interest (OI)

| Stage | Representation | Source |
|---|---|---|
| Kite raw | `openInterest`, `openInterestDayHigh`, `openInterestDayLow` — **only present in Full/184–188-byte packets**; decoder re-tags any OI-bearing full packet as `RawTickType.FULL_OI` | `KiteBinaryPacketDecoder.parseFullPacket` |
| Dhan raw | Historical: `open_interest` JSON array field, consumed only when `oi=true` requested (`DhanHistoricalClient.mapResponse`) | `DhanHistoricalClient.java` |
| Dhan live / Angel One raw (live) | Angel One Snap Quote (mode 3) includes OI per the Rust decoder; Dhan live OI is opaque (Rust-decoded, not independently confirmed in Java) | `rust/angel-decoder/src/decoder.rs` |
| Angel One historical | **Not applicable — no historical client exists** | — |
| Normalized | `NormalizedTick.openInterest`/`oiDayHigh`/`oiDayLow` (`Long`, nullable) | `VolumeAndOiNormalizer.normalizeOpenInterest(raw, tickType)` — null for tick types without OI (equities, LTP packets) |
| Candle | `CandleBar.openInterest` (`Long`, nullable) — last-observed OI in the bucket, not summed | `CandleAggregator` |
| DB column | `market_ticks.open_interest`/`open_interest_day_high`/`open_interest_day_low` (nullable `BIGINT`); `market_candles_1m.open_interest` (`BIGINT NOT NULL` — defaults applied for instruments without OI) | `V1__initial_schema.sql` |
| Kafka field | `.openInterest`/`.oiDayHigh`/`.oiDayLow` (tick) / `.openInterest` (candle) | — |
| Dhan-specific caveat | Exact-contract (expired option) and ATM-relative rolling-options historical OI series are **unavailable** — see `DHAN_INTEGRATION.md` §4 | `DhanHistoricalClient.fetchCandles()` expired-contract guard; no rolling-option client |

### Timestamp (exchange vs. ingress)

| Stage | Representation | Source |
|---|---|---|
| Kite raw | `exchangeTimestamp`/`lastTradedTimestamp` — epoch seconds, big-endian int, **only present in Full/Index packets**; Quote/LTP packets carry no exchange timestamp | `KiteBinaryPacketDecoder.parseFullPacket`/`parseIndexQuotePacket` |
| Dhan/Angel One raw | Angel One: `exchangeTimestamp` field at bytes 35–43 of all three live modes (little-endian); Dhan: opaque to Java | `rust/angel-decoder/src/decoder.rs` |
| Normalized | `NormalizedTick.exchangeTimestamp` (`Instant`, may be derived/estimated) + `NormalizedTick.timestampSource` (`TimestampSource` enum tagging whether the timestamp is exchange-reported or system-estimated) + `NormalizedTick.systemIngressTimestamp` (`Instant`, always present — captured at ingestion, not provider-supplied) + `NormalizedTick.lastTradedTimestamp` (`Instant`, nullable — Task 2.17: the provider's own last-traded-timestamp wire field, preserved **independently** of `exchangeTimestamp` rather than being collapsed into it; `exchangeTimestamp` still falls back to the last-traded-time value only when no genuine exchange timestamp is present, but that fallback no longer discards the distinct last-traded value) | `TimestampNormalizer.normalizeTimestamp(rawExchangeTimestamp, systemIngressTime, tickType)`, `KiteBinaryPacketDecoder.parseFullPacket` (derives `lastTradedTimestamp` independently of the `exchangeTimestamp` fallback) |
| Candle | `CandleBar.bucketStartTime`/`bucketEndTime` (bucket boundary, derived from timeframe, not a raw exchange timestamp pass-through) | `CandleBuilder`/`TimeFrameBucketResolver` |
| DB column | `market_ticks.time` (bucketing/ordering key, `TIMESTAMPTZ`), `market_ticks.system_ingress_time` (`TIMESTAMPTZ`), `market_ticks.exchange_timestamp` (nullable `TIMESTAMPTZ`), `market_ticks.last_traded_timestamp` (nullable `TIMESTAMPTZ`, added `V42`); `market_candles_1m.bucket` (`TIMESTAMPTZ`) | `V1__initial_schema.sql`, `V42__session_type_and_last_traded_timestamp.sql` |
| Kafka field | `.systemIngressTimestamp`/`.exchangeTimestamp`/`.timestampSource`/`.lastTradedTimestamp` (tick); `EventMetadata.timestamp` (envelope-level, always `Instant.now()` at publish time — distinct from the tick's own timestamps) | `EventMetadata.create()` |

### Instrument token / identity

| Stage | Representation | Source |
|---|---|---|
| Kite raw | `instrumentToken` — first 4 bytes of every sub-packet (big-endian `int`, masked unsigned) | `KiteBinaryPacketDecoder.parseSinglePacket` |
| Dhan raw | `SecurityId` + `ExchangeSegment` in subscribe JSON; composite-token conversion via `DhanInstrumentKey` | `../../src/main/java/com/marketdata/connectivity/dhan/DhanInstrumentKey.java` |
| Angel One raw | 25-byte token field (bytes 2–27) in each live packet mode; composite-token conversion via `AngelOneInstrumentKey` | `rust/angel-decoder/src/decoder.rs`, `../../src/main/java/com/marketdata/connectivity/angelone/AngelOneInstrumentKey.java` |
| Normalized | `NormalizedTick.instrumentToken` (`long`, provider-native token — **not yet canonical** at this stage) | `NormalizedTick` record |
| Canonical resolution | `CanonicalInstrumentIdResolver.resolve(providerName, token)` → `canonicalInstrumentId` (`String`), looked up against the instrument-master mapping tables populated per-provider (`KiteInstrumentMappingSyncService`, `DhanInstrumentMappingSyncService`, `AngelOneInstrumentMappingSyncService`) | `../../src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentIdResolver.java` (interface; exact impl not exhaustively re-verified in this pass) |
| Candle/DB | `CandleBar.instrumentToken`; `market_ticks.instrument_token`/`market_candles_1m.instrument_token` (`BIGINT`) — **DB/candle model still key by provider-native token, with canonical identity resolved separately** (see `V13__candle_canonical_identity.sql`) | `V1__initial_schema.sql`, `V13__candle_canonical_identity.sql` |
| Kafka field | `EventMetadata.instrumentToken` (provider-native) + `EventMetadata.canonicalInstrumentId` (nullable `String` — falls back to token-based Kafka partitioning if unresolved, per `EventMetadata`'s own Javadoc) | `EventMetadata.java` |
| Live-broker identity | `EventMetadata`/persistence paths resolve "which provider produced this event" via the fixed `LiveMarketDataProvider.current()` (always Kite) rather than a per-event provider tag — **there is no per-tick provider field in `NormalizedTick`/`CandleBar` today** | `LiveMarketDataProvider.java` Javadoc |

### Market depth (best-5 bid/ask)

| Stage | Representation | Source |
|---|---|---|
| Kite raw | `RawMarketDepth` — 5 bids + 5 asks, each `{qty(int), pricePaise(long), orders(short)}`, only in Full/184–188-byte packets | `KiteBinaryPacketDecoder.parseMarketDepth` |
| Angel One raw | 10×20-byte best-five entries in Snap Quote (mode 3) only; LTP/Quote modes carry none | `rust/angel-decoder/src/decoder.rs` |
| Dhan raw | Opaque to Java (Rust-decoded); FULL (RequestCode 21) subscription mode documented to include 5-level depth + OI | `../../src/main/resources/application.yml` comment on `DHAN_SUBSCRIPTION_MODE` |
| Normalized | `NormalizedTick.marketDepth` (`OrderBookDepth`, nullable — `null` when the tick type doesn't carry depth) + `.totalBuyQuantity`/`.totalSellQuantity` | `DepthNormalizationMapper.mapDepth()`, `VolumeAndOiNormalizer.normalizeOrderBookTotalQuantity()` |
| Candle | **Not carried into `CandleBar`** — depth is tick-level only; candles have no depth field | `CandleBar.java` (no depth field) |
| DB column | `market_ticks.market_depth` (`JSONB`, nullable) | `V1__initial_schema.sql` |
| Kafka field | `.marketDepth`/`.totalBuyQuantity`/`.totalSellQuantity` (tick topic only; no candle-topic depth field) | — |

## 3. Consumed / ignored / unavailable / derived — per provider summary

| Field | Kite | Dhan | Angel One |
|---|---|---|---|
| Price | **Consumed** (Java-decoded) | **Unavailable to Java** (Rust-only path; not independently verified in this repo's Java layer) | **Unavailable to Java** (Rust-only path) |
| Volume | **Consumed**, null for LTP/index tick types | Historical: **consumed**; Live: unavailable to Java | Live: unavailable to Java; Historical: **no client at all** |
| OI | **Consumed** for Full/FULL_OI packets only; **unavailable** for LTP/Quote/index | Historical: **consumed** when requested; expired-contract/rolling-option OI history: **unavailable by design** | Live Snap Quote: decoded in Rust only; Historical: **no client at all** |
| Exchange timestamp | **Consumed** for Full/Index packets; **derived/estimated** (falls back to system ingress time via `TimestampNormalizer`) for Quote/LTP packets lacking one | Unavailable to Java (Rust-only) | Decoded in Rust for all three live modes |
| Instrument token | **Consumed**, resolved to canonical ID via Kite-specific mapping sync | **Consumed**, resolved via Dhan-specific mapping sync (scrip-master-snapshot-only, no historical archive) | **Consumed**, resolved via Angel One-specific mapping sync |
| Market depth | **Consumed** (5-level) for Full packets only | FULL mode documented to include depth, but **unavailable to Java** (Rust-only path, not independently confirmed) | **Consumed** (5-level) for Snap Quote mode only; 20-level depth (mode 4) **never decoded** |

## 4. Why Dhan and Angel One raw fields are "unavailable to Java"

Both `DhanWebSocketFrameListener` and `AngelOneWebSocketFrameListener` forward complete binary
frames directly to the Rust sidecar bridge (`RustFrameForwardingBridge`) rather than parsing them
in the JVM; only Kite has a Java-side binary decoder (`KiteBinaryPacketDecoder`). This means the
field-level guarantees above for Dhan/Angel One **live** data describe the Rust decoder's behavior
(`rust/angel-decoder/src/decoder.rs` for Angel One; the equivalent Dhan Rust decoder was not
re-inspected in this documentation pass — confirm its exact field coverage directly in the `rust/`
tree before relying on parity claims with the Java `NormalizedTick`/DB/Kafka mapping described
above). If the Rust sidecar is disabled (`marketdata.rust-sidecar.enabled: false`, the default),
Dhan/Angel One live ticks have **no decode path into `NormalizedTick` at all** today.

## 5. Known gaps / unresolved mapping questions

- The exact code path turning Rust-decoded Dhan/Angel One packets back into a Java `NormalizedTick`
  (if one exists) was not traced in this pass — confirm whether `RustFrameForwardingBridge`'s
  output re-enters the same `DefaultTickNormalizationMapper` pipeline used for Kite, or a separate
  one, before documenting field parity as guaranteed.
- `CanonicalInstrumentIdResolver`'s exact implementation class/lookup mechanics were not
  exhaustively re-verified in this pass.
- The precise historical candle DB/Kafka mapping chain (`HistoricalCandleRecord` → Iceberg →
  research-dataset Kafka events) is out of scope for this live-tick-focused reference; see
  `../HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` and `../HISTORICAL_S2_S3_DATASET_CONTRACT.md` for
  that chain.
