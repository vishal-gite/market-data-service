# Service 1 — Live Market-Data Pipeline Deep Dive (Kite Connect WebSocket)

**Scope:** End-to-end trace of the live ingestion path — Kite WebSocket → connection
management → subscription management → binary packet decoding → canonical
normalization → instrument resolution → validation/quality → Kafka publication →
persistence → downstream consumption.

**Method:** Static, read-only source inspection only. No build, no running system,
no live market/Kite connection was available or used. Every claim below is
grounded in a specific file and approximate line range; where evidence was
insufficient the claim is explicitly labeled `BLOCKED` or `INFERRED`.

**Evidence labels used:** `VERIFIED_IN_SOURCE` (the code does X, read directly),
`DOCUMENTED_NOT_LIVE_VERIFIED` (stated in docs/comments, not confirmed by
execution), `TEST_VERIFIED` (an existing test exercises this behavior),
`BLOCKED` (no live environment, cannot confirm), `INFERRED` (reasoned from
adjacent code, not a direct read), `RECOMMENDED` (this report's suggestion,
not a finding).

**Note on prior engagement:** A separate, earlier engagement already fixed
dead-socket detection/reconnect transitions in `ConnectionHealthMonitorImpl`,
`ExchangeTimestampNormalizer`, `MicrometerPublishingMetrics`, and
`ProviderFreshnessHealthIndicator` (visible as uncommitted changes in the
working tree). Those fixes are **not** re-litigated here. Any defect
mentioned below in those classes is called out explicitly as **NEW** evidence
found during this audit, separate from that prior work.

---

## Stage 0 — Pipeline map (classes and DTOs per stage)

| # | Stage | Primary class(es) | Input | Output |
|---|---|---|---|---|
| 1 | WS transport | `JavaNetKiteWebSocketClient`, `WebSocketFrameListener` | raw TCP/TLS frames | `ByteBuffer` binary frame / JSON text frame |
| 2 | Connection state | `ConnectionStateManager`, `WebSocketConnection`, `ConnectionRegistry` | lifecycle callbacks | `ConnectionState` transitions + published events |
| 3 | Reconnect | `ReconnectManager`, `ReconnectPolicy` | `DISCONNECTED`/`FAILED` events | scheduled reconnect attempt |
| 4 | Auth | `KiteAuthServiceImpl`, `KiteConnectAuthProvider`, `AesTokenEncryptionService`, `JdbcAccessTokenRepository` | OAuth callback (request_token) | encrypted `AuthSession` / decrypted access token string |
| 5 | Subscription | `SubscriptionServiceImpl`, `SubscriptionReconciler`, `SubscriptionCapacityManager` | `SubscriptionPlan`/`SubscriptionTarget` | `{"a":"subscribe",...}` / `{"a":"mode",...}` WS text frames |
| 6 | Adaptive selection | `AdaptiveSubscriptionSelectionEngine` + 28 collaborator classes | `MarketContext`, instrument universe, liquidity observations | `SelectionRunResult` / `SelectionDecision` → desired `SubscriptionTarget`s |
| 7 | Binary decode | `KiteBinaryPacketDecoder`, `BinaryPacketReader`, `RawTickType` | raw binary `ByteBuffer` frame | `List<RawQuotePacket>` (via `RawPacketEnvelope`) |
| 8 | Instrument resolution | `InMemoryInstrumentResolver` (token→`Instrument`), `CanonicalInstrumentIdResolver` (token→canonical UUID string, publish-time only) | `instrumentToken` (long) | `Optional<Instrument>` / `Optional<String>` canonical id |
| 9 | Normalization | `MarketDataNormalizationServiceImpl`, `DefaultTickNormalizationMapper`, `ExchangeTimestampNormalizer`, `PriceUnitConverter`/`SegmentPriceUnitConverter`, `VolumeAndOiNormalizer` | `RawQuotePacket` + `Instrument` | `NormalizedTick` wrapped in `EnrichedNormalizedEvent` |
| 10 | Quality/validation | `MarketDataQualityValidatorImpl` + `QualityRule` impls, `MemoryBoundedTickDeduplicator`, `SpikeFilter`, `PriceVelocityTracker` | `NormalizedTick` | `QualityCheckResult` (pass/warn/quarantine) |
| 11 | Quarantine | `KafkaDlqQuarantineHandler`, `QuarantineEnvelope` | rejected tick + violation | message to quality-DLQ Kafka topic or disk spool |
| 12 | Ingestion buffering | `BoundedQueueIngestionBuffer` (interface named `IngestionRingBuffer`, actually an `ArrayBlockingQueue`) | normalized/raw envelope | queued item or dropped-with-metric |
| 13 | Kafka publication | `MarketDataPublishingServiceImpl`, `KafkaTickEventPublisher`, `PartitionKeyResolver`, `NormalizedTickSerializer` | `NormalizedTick` | `ProducerRecord<String,Object>` (JSON value) on tick topic |
| 14 | Persistence | `TickBatchBuffer`, `BatchAccumulator`, `AsyncTimescaleBatchWriter`, `JdbcTimescaleTickRepository` | `NormalizedTickEnvelope` | batched JDBC insert into TimescaleDB hypertable |
| 15 | Gap recovery | `GapDetectionService`, `GapRecoveryEventListener`, `HistoricalDataService` | connection outage interval | historical 1-minute candles (not live ticks) backfilled + published |
| 16 | Health/metrics | `observability.health.*`, `observability.metrics.*` | pipeline state | Spring Boot Actuator health tree + Micrometer meters |

---

## 1. WebSocket connection lifecycle

`VERIFIED_IN_SOURCE`

### States
`ConnectionState` enum (`src\main\java\com\marketdata\connectivity\model\ConnectionState.java:3-9`):

```java
DISCONNECTED(false, false),
CONNECTING(false, false),
CONNECTED(true, true),
RECONNECTING(false, false),
SUSPENDED(false, false),
FAILED(false, false);
```

Only `CONNECTED` is `isAlive()==true && canTransmit()==true`. There is no
separate "draining"/"closing" state; shutdown goes straight to `DISCONNECTED`.

### Transitions and triggers
- `JavaNetKiteWebSocketClient.connect(...)` sets `CONNECTING` before the
  handshake, `CONNECTED` after a successful handshake, `FAILED` on handshake
  failure (`connectivity\websocket\JavaNetKiteWebSocketClient.java:61-99`).
- `disconnect(...)` and the frame listener's close/error callbacks drive the
  connection to `DISCONNECTED` (`JavaNetKiteWebSocketClient.java:102-120`;
  `WebSocketFrameListener.java:199-219, 232-242`).
- `WebSocketConnectionManagerImpl.startPrimaryConnection()` sets `SUSPENDED`
  when there is no valid access token; `executeReconnect(...)` does the same
  if the token became invalid before a reconnect attempt
  (`connectivity\manager\WebSocketConnectionManagerImpl.java:75-84, 125-132`).
- `onConnectionStateChanged(...)` reacts to `DISCONNECTED`/`FAILED` by asking
  `ReconnectManager.scheduleReconnect(...)`, which itself drives the state to
  `RECONNECTING`, or to `SUSPENDED` once attempts are exhausted
  (`WebSocketConnectionManagerImpl.java:105-114`; `ReconnectManager.java:66-103`).
- `ConnectionHealthMonitorImpl.auditLiveness()` can force a confirmed stale
  socket to `DISCONNECTED` (this is the previously-fixed dead-socket path —
  not re-litigated here; `ConnectionHealthMonitorImpl.java:62-101`).
- `ConnectionStateManager.transitionState(...)` is `synchronized`, is a no-op
  for same-state transitions, and publishes a Spring application event on
  every real transition (`connectivity\connection\ConnectionStateManager.java:27-51`).

### Thread safety
`WebSocketConnection` stores socket reference, state, timestamps,
reconnect-failure count and reconnect-pending flag as `AtomicReference`/
`AtomicLong`/`AtomicBoolean` fields (`WebSocketConnection.java:15-27`), but a
multi-field state change (e.g., set state **and** reset failure counter) is
not one atomic unit — a concurrent reader could observe an intermediate
combination. `ConnectionStateManager` itself holds no mutable per-connection
state. **New finding (not part of the prior engagement's fix set):**
`WebSocketFrameListener` keeps plain (non-atomic, non-volatile) fields
`fragmentBuffer` and `discardingOversizedMessage`
(`connectivity\websocket\WebSocketFrameListener.java:33-35`) with no
synchronization in the inspected methods; this is safe only if the
underlying WS client guarantees serialized callback delivery per socket,
which is not asserted anywhere in the listener itself — `INFERRED` risk, not
confirmed defect.

---

## 2. Authentication & reconnect logic

`VERIFIED_IN_SOURCE`

### Kite auth/token flow
- `KiteConnectAuthProvider.exchangeToken(String)` calls Kite Connect's
  `generateSession(requestToken, apiSecret)`
  (`auth\provider\KiteConnectAuthProvider.java:37-43`).
- `KiteAuthServiceImpl.processCallback(...)` validates the OAuth callback,
  exchanges the request token, **encrypts** both access and public tokens,
  sets expiry to 06:00 IST the following day, deactivates prior sessions,
  and persists the new one (`auth\service\KiteAuthServiceImpl.java:67-111`).
- Encryption is AES/GCM/NoPadding with a random 12-byte IV per token
  (`auth\service\AesTokenEncryptionService.java:18-56`); encrypted fields are
  stored in `auth_session_tokens` via `JdbcAccessTokenRepository.java:47-81`.
- `getValidDecryptedAccessToken()` marks expired sessions `EXPIRED` and
  decrypts on read (`KiteAuthServiceImpl.java:114-135`).
- **There is no token-refresh API call in this codebase** — Kite Connect's
  daily token model requires a fresh human-driven OAuth callback; a new
  `KiteSessionAuthenticatedEvent` triggers `WebSocketConnectionManagerImpl`
  to (re)start the connection (`KiteAuthServiceImpl.java:185-189`;
  `WebSocketConnectionManagerImpl.java:117-120`). If no human re-auth happens
  before the prior session's expiry, the connection manager suspends rather
  than reconnects (see transitions above) — this is a **manual-intervention
  dependency** for sustained live-data availability across session
  boundaries, not a defect, but worth flagging for reliability assessment.

### Reconnect backoff
`ReconnectPolicy` (`connectivity\reconnect\ReconnectPolicy.java`) is a record
with `minBackoff`, `maxBackoff`, `maxAttempts`. Default:
`minBackoff=500ms, maxBackoff=10s, maxAttempts=Integer.MAX_VALUE` (`:12-14`).
Actual formula — **exponential ceiling with full jitter**:

```java
long expFactor = minMs * (1L << Math.min(attempt, 20));
long ceiling = Math.min(maxMs, expFactor);
long jitteredMs = ThreadLocalRandom.current().nextLong(minMs, Math.max(minMs + 1, ceiling + 1));
```
(`ReconnectPolicy.java:17-28`)

`application.yml` configures `reconnect-backoff-min: 500ms`,
`reconnect-backoff-max: 10s`, `reconnect-max-attempts: 0` (treated as
unlimited by `ReconnectManager.policyFrom(...)`,
`connectivity\reconnect\ReconnectManager.java:50-56`;
`application.yml:140-142`). Attempt counters reset on
`WebSocketConnection.setState(CONNECTED)` (`WebSocketConnection.java:35-46`).

### Reconnect vs. data continuity
On successful reconnect, `connectConnection(...)` calls
`replayActiveSubscriptions(...)`, which reloads active/pending-add/dispatched
subscription **records from the database** and resends subscribe batches of
up to 100 tokens, reapplying modes
(`WebSocketConnectionManagerImpl.java:135-196`). This restores *subscriptions*,
not *data*. **No tick replay occurs here.** Ticks lost during the outage
window are only addressed later by `GapDetectionService`, and only as
**historical 1-minute candles**, not raw ticks (see §7 and the final
assessment).

---

## 3. Subscription acknowledgement & adaptive selection

`VERIFIED_IN_SOURCE`

### Subscribe path and ACK
`SubscriptionServiceImpl.executeReconciliation()` computes a desired
`SubscriptionPlan` and `applySubscriptionPlan()` sends batches (≤100 tokens)
via `webSocketClient.sendSubscribe(conn, batch)`, then
`sendSetMode(...)` per mode (`subscription\service\SubscriptionServiceImpl.java:96-143, 207-328`).
`JavaNetKiteWebSocketClient.sendSubscribe()` builds `{"a":"subscribe","v":[...]}`
and waits up to 5s only for the **local** `sendText` future to complete
(`connectivity\websocket\JavaNetKiteWebSocketClient.java:128-138, 182-188`).

**There is no subscribe ACK tracking.** `WebSocketFrameListener.onText()`
notes explicitly that Kite has no formal subscribe/unsubscribe
acknowledgement frame; it logs text error frames but never correlates a
response back to specific tokens or subscription records
(`WebSocketFrameListener.java:156-181`). So `DISPATCHED` status in the DB
means "sent on the wire," not "confirmed by Kite." Subscription state is
therefore inferred, never verified against the provider.

### Capacity model
`SubscriptionCapacityManager.validateCapacity()` compares
`currentActiveCount + incomingNewCount` against
`connectionIds.size() * maxPerConnectionLimit`
(`subscription\manager\SubscriptionCapacityManager.java:36-56`). Config: one
WS connection × 3,000 tokens (`application.yml:75-78`). Capacity validation
and slot allocation are separate synchronized calls, not one atomic
reservation — a race between `executeReconciliation()` (synchronized) and
the non-synchronized `subscribeManual()` path is possible
(`SubscriptionServiceImpl.java:96, 373-377`).

### Adaptive subscription selection algorithm (from source)
Mode gate: engine only drives live subscriptions in `ADAPTIVE` mode; in
`SHADOW` it evaluates/audits without affecting live subscriptions; default
and currently-configured mode is `LEGACY` (no adaptive engine effect)
(`SubscriptionServiceImpl.java:101-132`; `application.yml:190-193`).

Pipeline when active:
1. **Universe discovery** — `AdaptiveSubscriptionSelectionEngine.evaluate()`
   snapshots `MarketContext` and instrument-master version, adds benchmark
   indexes, then for each configured underlying calls
   `CandidateInstrumentProvider.optionDiscovery()` →
   `InstrumentUniverseDiscovery` (non-expired chains/futures from
   `InstrumentResolver`, de-duplicated by contract identity/token)
   (`selection\AdaptiveSubscriptionSelectionEngine.java:85-100,192-207`;
   `CandidateInstrumentProvider.java:20-35`;
   `InstrumentUniverseDiscovery.java:25-98`).
2. **Expiry selection** — `ExpirySelectionPolicy.select()` filters past
   dates, optionally keeps nearest/next/latest-in-nearest-month expiries,
   caps at configured max (options 3, futures 2)
   (`ExpirySelectionPolicy.java:18-42`; `application.yml:199-204`).
3. **Strike range** — `DynamicStrikeRangeCalculator.select()` finds nearest
   strike to spot, scales baseline wings by `MarketRegime`
   (low/normal/high-VIX multipliers 0.75/1.0/1.5), and in `HYBRID` policy
   selects strikes inside baseline wings **or** expected-move-implied range
   (falls back to fixed wings if no expected move)
   (`DynamicStrikeRangeCalculator.java:20-78`; `application.yml:205-214,231-233`).
   `CoverageConstraintEvaluator` marks CE/PE pairs within `coverage-wings`
   (=2) of ATM as mandatory coverage (`CoverageConstraintEvaluator.java:18-52`).
4. **Tiering** — in-range options → T1 (if required for coverage) or T2;
   out-of-range options retained as T3 (monitoring); benchmarks are T0;
   selected futures are T4
   (`AdaptiveSubscriptionSelectionEngine.java:146-158,192-250`).
5. **Liquidity ranking** — `LiquidityRankingEngine` scores each token from
   the latest `LiquidityObservation` (volume/OI/spread-tightness/depth,
   peer-percentile, configurable weights, default 2-minute freshness
   window); stale/absent/future-dated observations score zero
   (`LiquidityRankingEngine.java:32-126`; `InstrumentDataQualityEvaluator.java:14-23`;
   `application.yml:248-254`). Observations are populated purely from the
   **live Kite tick stream itself** via `InMemoryMarketObservationProvider`
   (a `ConcurrentHashMap` of latest tick stats per token)
   (`InMemoryMarketObservationProvider.java:16-48`) — i.e., the selection
   engine is self-referential: it uses already-flowing ticks to decide what
   else to subscribe to, so newly-added tokens start with no liquidity
   history.
6. **Market regime** — `MarketContextProvider` derives regime from India VIX
   thresholds (≤15 low, ≥25 high) with hysteresis=1, 5-minute freshness
   window on spot/VIX ticks (`MarketContextProvider.java:35-107`;
   `application.yml:214-221`). Regime changes do **not** themselves trigger
   a re-run; the next scheduled reconciliation just picks up the latest
   snapshot — there is no event-driven "regime changed → re-select now" path.
7. **Budget/priority** — `SubscriptionBudgetManager.select()` orders by tier,
   required-coverage-first, score, priority weight, identity, and enforces
   total (150), per-underlying-option (48), and per-tier caps (T0 8 / T1 80 /
   T2 50 / T3 30 / T4 20) (`SubscriptionPriorityManager.java:14-21`;
   `SubscriptionBudgetManager.java:24-63`; `application.yml:222-230`).
8. **Anti-churn** — `AntiChurnSelectionManager.apply()` (synchronized)
   requires repeated-observation confirmation before adding/promoting/
   demoting/removing, enforces minimum dwell and cooldown windows (2 min
   cooldown, 5 min dwell, 2 confirmations, promote ≥0.75, demote hysteresis
   ≥0.45) (`AntiChurnSelectionManager.java:37-169`; `application.yml:224-229`).

**Rerun triggers:** `SubscriptionLifecycleManager` every 30s, plus
`SubscriptionMaintenanceScheduler` cron at 09:14, every 3 min (09:00-15:xx
weekdays), and 15:35 IST (`SubscriptionLifecycleManager.java:48-64`;
`SubscriptionMaintenanceScheduler.java:23-43`). No market-event-driven
trigger exists.

### Reconciliation semantics
`SubscriptionReconciler` diffs **desired targets vs. local DB records**
keyed by instrument token — it has no visibility into Kite's actual
subscribed set (consistent with §3's "no ACK" finding), so "divergence" is
inferred from local bookkeeping only, not verified against the provider
(`subscription\manager\SubscriptionReconciler.java:26-74`).

### Error handling
Subscribe/unsubscribe/mode dispatch catches `Exception`, logs, and marks the
batch `FAILED` with **no retry/backoff** in that code path; a disconnected
socket simply leaves new adds pending for the next reconciliation cycle
(`SubscriptionServiceImpl.java:234-245,292-307,324-328,360-364`). There is no
subscription-level quarantine mechanism.

---

## 4. Instrument-token → canonical instrument mapping

`VERIFIED_IN_SOURCE`

Two **separate** resolvers exist for two different purposes:

1. **Normalization-time resolver** — `MarketDataNormalizationServiceImpl`
   calls `instrumentResolver.resolveByToken(rawPacket.instrumentToken())`
   (an `InMemoryInstrumentResolver`, snapshot-based, `AtomicReference` to an
   immutable map with read/write locks for reload —
   `InMemoryInstrumentResolver.java:24-43,111-168`) to get an `Instrument`
   (exchange/symbol/tick-size metadata) used for price-scale/segment lookups
   during normalization. **A miss returns `Optional.empty()` → `null` is
   passed to the mapper, not an exception.** The quality validator then
   rejects the tick for `INSTRUMENT_IDENTITY_UNAVAILABLE`
   (`quality\validator\MarketDataQualityValidatorImpl.java` ~93-151) and the
   normalization service treats that as a failed/quarantined result
   (`normalization\service\MarketDataNormalizationServiceImpl.java` ~72-108).
   So: unmapped token → **quarantined, not silently dropped, not an
   exception**.
2. **Publish-time canonical-ID resolver** — `CanonicalInstrumentIdResolver`
   is a read-optimized in-memory `(provider, providerInstrumentId) →
   canonicalInstrumentId` cache, populated at startup from
   `CanonicalInstrumentMappingService.buildFullSnapshot()` and kept current
   via `@TransactionalEventListener(phase=AFTER_COMMIT) onMappingChanged`
   (`instrument\canonical\CanonicalInstrumentIdResolver.java:33-97`).
   `MarketDataPublishingServiceImpl.publishNormalizedTick()` calls
   `canonicalIdResolver.resolve(ProviderName.KITE, tick.instrumentToken())`
   per tick (`publishing\service\MarketDataPublishingServiceImpl.java:60-64`).
   A miss returns `Optional.empty()` → `PartitionKeyResolver` falls back to
   `"kite:" + instrumentToken` as the Kafka key and records a fallback
   metric + rate-limited warning (`publishing\kafka\PartitionKeyResolver.java:53-64`).
   This is a **deliberate, documented best-effort fallback** (see the
   class's own Javadoc), not a bug — but it means partitioning-by-canonical-id
   is only as complete as instrument-mapping sync coverage, and a sustained
   high fallback-metric rate would indicate mapping lag, which is
   observable but not alerted on by any health indicator found in this audit
   (`BLOCKED`/gap — no health indicator keys off
   `recordCanonicalIdFallback()` in the inspected `observability.health`
   classes).

---

## 5. Binary packet decoding (`KiteBinaryPacketDecoder`)

`VERIFIED_IN_SOURCE`

### Dispatch
The decoder reads a 2-byte packet count, then per-packet a 2-byte length,
and dispatches **by that sub-packet length** (`KiteBinaryPacketDecoder.java:46-61`).
`RawTickType.fromLength` (`ingestion\model\RawTickType.java:21-29`) and the
decoder's switch (`KiteBinaryPacketDecoder.java:89-105`):

| Sub-packet length (bytes) | Type |
|---:|---|
| 8 | LTP |
| 28 | INDEX_QUOTE (no exchange timestamp) |
| 32 | INDEX_QUOTE (with exchange timestamp) |
| 44 | QUOTE |
| 184 | FULL (normalized to `FULL_OI`) |
| 188 | FULL_OI (with OI extension) |
| other | UNKNOWN → logged + skipped |

### Byte-offset layout (offsets relative to start of each sub-packet; all
multi-byte fields big-endian; integer price fields are **paise**, i.e. no
implicit divide-by-100 inside the decoder):

| Type | Field | Offset | Size | Notes |
|---|---|---:|---:|---|
| all | instrument token | 0 | 4 | unsigned int32 widened to long |
| LTP (8) | last price | 4 | 4 | unsigned int32, paise |
| Index quote (28/32) | LTP/high/low/open/close | 4/8/12/16/20 | 4 each | unsigned int32, paise |
| Index quote (28/32) | price change | 24 | 4 | read, discarded |
| Index quote (32 only) | exchange timestamp | 28 | 4 | unsigned int32 epoch-seconds; **absent entirely in the 28-byte variant** |
| Quote (44) | LTP / last-traded qty / avg price / volume | 4/8/12/16 | 4 each | LTP+avg unsigned (paise), qty signed, volume unsigned |
| Quote (44) | total buy/sell qty | 20/24 | 4 each | signed int32 |
| Quote (44) | open/high/low/close | 28/32/36/40 | 4 each | unsigned int32, paise |
| Full (184/188) | LTP/qty/avg/volume | 4/8/12/16 | 4 each | same encodings as quote |
| Full | total buy/sell qty | 20/24 | 4 each | signed int32 |
| Full | open/high/low/close | 28/32/36/40 | 4 each | unsigned int32, paise |
| Full | last-traded timestamp | 44 | 4 | unsigned int32 epoch-seconds |
| Full | open interest / day-high-OI / day-low-OI | 48/52/56 | 4 each | unsigned int32 |
| Full | exchange timestamp | 60 | 4 | unsigned int32 epoch-seconds; **falls back to last-traded-timestamp field if zero** |
| Full | 5 bid + 5 ask depth levels | 64-183 | 12/level | per level: signed int32 qty, unsigned int32 paise price, unsigned 2-byte order count, 2-byte pad |
| Full_OI (188) | OI extension | 184-187 | 4 | read and skipped |

(Full layout documented in-source at `KiteBinaryPacketDecoder.java:160-179`;
actual reads at `:188-253`.)

### 28-byte index-quote packet & timestamp absence
The 28-byte variant has **no exchange-timestamp bytes at all** (it ends at
byte 24-27 with the discarded price-change field). The decoder initializes
`exchangeTime = null` and only reads offset 28 when `length >= 32`
(`KiteBinaryPacketDecoder.java:123-133`), passing `null` straight into
`RawQuotePacket` (`:135-138`). **The raw decoder does not substitute zero or
any fallback timestamp for the 28-byte case** — it is `ExchangeTimestampNormalizer`
downstream (separately already fixed in the prior engagement) that must
decide what to do with a `null` exchange timestamp. No new defect found in
the decoder's own null-propagation here.

### Allocation / object reuse
`decode()` allocates a fresh `ArrayList` per call; every sub-packet parse
method does `new RawQuotePacket(...)` (`:111,135,153,226`); full packets
additionally allocate new bid/ask arrays, `RawDepthLevel` instances, and a
`RawMarketDepth` per tick (`:234-253`). `RawPacketEnvelope`, `RawQuotePacket`,
`RawMarketDepth` are Java `record`s. **No object pooling anywhere in the
decoder** — every tick, including full-depth packets (10 depth-level
allocations each), causes multiple fresh heap allocations. Given the
project's stated low-GC-pressure goal, this is a genuine gap, not an
assumption of success: `VERIFIED_IN_SOURCE` the decoder performs per-tick
allocation, not reuse.

### Decoder error handling
- Invalid envelope bounds → logged, empty list returned (one-byte heartbeat
  is a special-cased exception) (`:37-44`).
- Missing/overrunning length header → warning logged, loop **breaks**,
  preserving already-decoded packets (`:55-66`).
- Per-sub-packet parse exceptions → caught and logged; a `finally` advances
  the read position past that packet so one bad sub-packet does not corrupt
  parsing of subsequent ones in the same frame (`:71-83`).
- Unknown length → warning + skip (`:99-105`).

### Test coverage (from `KiteBinaryPacketDecoderTest.java`, `TEST_VERIFIED`)
Covered: truncated packet, heartbeat single byte, multi-packet (2×LTP) frame
with packet-count/length headers, a 32-byte index packet with timestamp.
**Gaps found:** no explicit test for the 28-byte (no-timestamp) index-quote
case, no oversized-length case, no 188-byte OI-extension case, no
zero-exchange-timestamp-fallback-to-last-traded-time case, and no case
where a malformed middle packet in a multi-packet frame is followed by a
valid later packet. These are `RECOMMENDED` additions, not confirmed bugs.

---

## 6. Timestamp semantics

`DOCUMENTED_NOT_LIVE_VERIFIED` for runtime behavior; `VERIFIED_IN_SOURCE` for
code logic. `ExchangeTimestampNormalizer` was fixed by the prior engagement
and is **not re-litigated**. What this audit adds: the raw decoder (§5) never
fabricates an exchange timestamp for the 28-byte packet (stays `null`) and
falls back to the last-traded-timestamp field only inside the 184/188-byte
full-packet parser when that field reads zero — both are decoder-level facts
the normalizer consumes, confirmed directly in `KiteBinaryPacketDecoder.java`
(see table above). No new defect was found in the interaction between the
decoder's `null`/fallback behavior and the (already-fixed) normalizer.

---

## 7. Out-of-order / duplicate / missing-event handling

`VERIFIED_IN_SOURCE`

### Deduplication
`MemoryBoundedTickDeduplicator` key is **not** sequence-based and **not** a
full-tick hash — it's a composite signature of
`instrumentToken + lastPrice + totalVolume + openInterest +
exchangeTimestamp.toEpochMilli()` (millisecond precision)
(`quality\deduplication\MemoryBoundedTickDeduplicator.java:15-16,55-63`).
Bound: `marketdata.quality.max-tracked-instruments` (default 262,144); **no
TTL/LRU eviction** — once capacity is reached, adding a new token throws
`IllegalStateException` (`:18-45`). A confirmed duplicate increments a
metric, returns an `INFO`-severity quarantined result but is **explicitly
not sent to the DLQ** (`publishToQuarantine=false`), so duplicates are
counted and silently absorbed, not inspectable downstream
(`MarketDataQualityValidatorImpl` ~149-156).

Two different ticks with the same price/volume/OI/timestamp-to-the-ms
(e.g., a legitimate still-quote repeated by the exchange) would be treated
as a duplicate and dropped even if it is not a true network-level
duplicate — this is a real precision tradeoff, not necessarily a bug, but a
reliability-relevant characteristic worth flagging: `INFERRED` risk of
false-positive dedup on genuinely repeated quiet-market quotes.

### Gap detection — connection-outage based, not sequence/heartbeat based
`GapDetectionService`/`GapRecoveryEventListener` detect a "gap" purely from
**connection outage duration** (disconnect timestamp → reconnect timestamp),
not from any Kite sequence number, per-tick timestamp delta, or heartbeat
miss count. Outages under 1 minute are ignored; longer ones are aligned to
1-minute buckets (`recovery\gap\GapDetectionService.java` ~25-70;
`GapRecoveryEventListener.java` ~39-69).

**Critical finding for the final assessment:** `recoverTokenGap` fetches
**missing 1-minute historical candles** via Kite's historical REST API and
publishes **finalized candle bars**, saving a `DataGapRecord` with source
`KITE_HISTORICAL_API` / status `RECOVERED_HISTORICAL` (failures →
`FAILED`/`NONE`) (`GapDetectionService.java` ~72-137). **There is no live
tick replay anywhere in this path.** Gap recovery backfills *minute-bar
candles*, not the individual ticks a downstream Greeks/microstructure
consumer would need. Anything under a 1-minute outage is not recovered at
all (explicitly ignored). This was independently confirmed in both the
normalization-stage and persistence-stage explorations — no live-tick replay
mechanism exists anywhere in the audited pipeline.

---

## 8. Stale data handling

`VERIFIED_IN_SOURCE` (code) / `BLOCKED` (runtime thresholds' real-world
adequacy cannot be confirmed without a live feed).

- `TimestampFreshnessRule`: warning-only (not critical/reject) if exchange
  timestamp is >1500ms in the future or >10,000ms stale (configurable
  `max-future-drift-ms`/`max-staleness-ms`); a **null** exchange timestamp
  is ignored by this rule entirely (`quality\rule\TimestampFreshnessRule.java` ~18-75) —
  meaning the 28-byte index-quote packets with no timestamp (§5/§6) get *no*
  freshness check at all from this rule, by construction.
- `WebSocketLivenessHealthIndicator`: DOWN when disconnected or packet
  silence exceeds a configured threshold (`observability\health\WebSocketLivenessHealthIndicator.java` ~82-111).
- `ProviderFreshnessHealthIndicator` (already fixed by the prior engagement,
  not re-litigated): DOWN for an enabled-but-disconnected/unauthenticated/
  silent provider beyond threshold; disabled providers and off-session
  staleness do not fail it (`observability\health\ProviderFreshnessHealthIndicator.java` ~77-143).

---

## 9. Backpressure

`VERIFIED_IN_SOURCE`

Two buffer implementations exist: `BoundedQueueIngestionBuffer` and
`IngestionRingBuffer` (interface). The wiring (`IngestionPipeline`,
`MarketDataIngestionServiceImpl`) depends on the **`IngestionRingBuffer`
interface**, and `BoundedQueueIngestionBuffer` is the only `@Component`
implementation found — so despite the "ring buffer" name in both the
interface and some comments, the **actual runtime implementation is a
plain `ArrayBlockingQueue`**, not a true lock-free ring buffer
(`ingestion\buffer\BoundedQueueIngestionBuffer.java:44-59`). `offer()` is
non-blocking: on a full queue it **rejects the new item** (drop-newest
semantics), increments a dropped-count/overflow metric, logs
(rate-limited), and returns `false` — it never blocks and never evicts the
oldest queued item. `MarketDataIngestionServiceImpl` records
`RING_BUFFER_DROPPED` on a `false` return. **Naming/behavior mismatch** is a
documentation-accuracy finding (the code comment calls it a lock-free ring
buffer; it is a bounded blocking queue used non-blockingly), not a
functional defect by itself — but it does mean backpressure is "drop
newest," which for a live feed means the **most recent** tick is the one
lost under sustained overload, the opposite of typical "drop oldest" ring-
buffer semantics some engineers might assume from the name.

Separately, `TickBatchBuffer` (persistence stage) is a genuinely bounded
`ArrayBlockingQueue` + concurrent emergency deque with its own fail-stop
backpressure escalation (see §12) — distinct from the ingestion buffer.

---

## 10. Thread safety & memory allocation (cross-cutting)

`VERIFIED_IN_SOURCE`

| Component | Mechanism | Risk noted |
|---|---|---|
| `WebSocketConnection` | Atomics per field | Multi-field transitions not atomic as a unit |
| `WebSocketFrameListener` | plain fields `fragmentBuffer`, `discardingOversizedMessage` | No synchronization; relies on serialized callback delivery (unasserted) — **new finding, not previously fixed** |
| `InMemoryInstrumentResolver` | `AtomicReference` snapshot + read/write lock for reload | Sound snapshot-swap pattern |
| `AntiChurnSelectionManager` | `ConcurrentHashMap` + synchronized `apply()` | Sound |
| `SubscriptionCapacityManager` | synchronized methods, but validate+allocate are 2 separate calls | Possible race between concurrent `subscribeManual()` (unsynchronized) and scheduled reconciliation |
| `MarketContextProvider` | concurrent maps + volatile fields, but `stableRegime` read/transition not synchronized | Possible race on regime snapshot reads |
| `MarketDataQualityValidatorImpl` | 1024 striped locks + concurrent token-state map + admission semaphore | Sound serialization per token |
| `PriceVelocityTracker`/`SpikeFilter` | `ConcurrentHashMap` per-token state, but read-then-write is not one atomic transaction | Concurrent calls for the same token could interleave velocity computation |
| `BatchAccumulator` | `ConcurrentLinkedQueue` + `AtomicInteger`, capacity check + enqueue not atomic as a unit | Possible brief overshoot of `maxCapacity` under concurrent producers |
| `TickBatchBuffer` | bounded `ArrayBlockingQueue` + concurrent emergency deque + atomics | Sound |
| `PublisherCircuitBreaker` | atomic state/counters/timestamps | Sound |

**Allocation:** Per-tick allocation is the norm throughout the pipeline —
`KiteBinaryPacketDecoder` (§5), `DefaultTickNormalizationMapper` (builds a
new `NormalizationContext`, normalized price/volume values, an
`OrderBookDepth`, a `NormalizedTick`, and an `EnrichedNormalizedEvent` per
packet — `normalization\mapper\DefaultTickNormalizationMapper.java` ~36-103).
**No object pooling was found anywhere in the audited live path.** This
directly contradicts an assumption of "low-GC-pressure by design" — the
stated goal is not reflected in the decode/normalize hot path as currently
implemented. This is a factual, source-grounded finding, not speculation.

---

## 11. Kafka ordering/partitioning

`VERIFIED_IN_SOURCE`

`KafkaTickEventPublisher.publish(MarketEventEnvelope<NormalizedTick>)` builds
`ProducerRecord<String,Object>(topic, key, envelope)` — the **envelope
object itself** is the producer value (not a pre-serialized `byte[]`); Spring
Kafka's configured `JsonSerializer`/the custom `NormalizedTickSerializer`
(Jackson `ObjectMapper.writeValueAsBytes`, **JSON, not Avro/Protobuf**)
performs the actual byte serialization
(`publishing\kafka\KafkaTickEventPublisher.java` ~49-64;
`publishing\serializer\NormalizedTickSerializer.java:14-44`).

**Partition key — real class is `PartitionKeyResolver`:**
```java
String canonicalId = metadata.canonicalInstrumentId();
if (canonicalId != null && !canonicalId.isBlank()) {
    return canonicalId;
}
metrics.recordCanonicalIdFallback();
return "kite:" + metadata.instrumentToken();
```
(`publishing\kafka\PartitionKeyResolver.java:53-64`)

This **does** match Phase 1/2/3 documentation's claim that the canonical
instrument ID is used for partitioning — confirmed via the publish-time
resolver chain in §4 (`MarketDataPublishingServiceImpl` →
`CanonicalInstrumentIdResolver` → `PartitionKeyResolver`). The fallback to
a provider-qualified raw token (`"kite:" + token`) is deliberate and
metered, not a silent discrepancy, but means **partition-key consistency
for a given instrument is only guaranteed once its canonical mapping is
synced** — before that, a tick might key on the raw token, and once mapped,
subsequent ticks for the same instrument key on the canonical id, which
**could temporarily split one instrument's ticks across two different
partitions** (fallback-key vs canonical-key) around the moment mapping sync
completes. This is a genuine, source-confirmed ordering-consistency edge
case worth flagging (`INFERRED` from the two code paths, not runtime
observed).

**Retry/ordering:** `PublisherRetryPolicy` is an **empty class** — no
application-level retry/backoff logic is implemented there
(`publishing\retry\PublisherRetryPolicy.java`, entire file). A failed Kafka
send is routed to `PublishingDlqHandler`/`FallbackDiskSpooler` (JSON-line
disk spool with fsync) and the publish future completes exceptionally;
**the publisher does not itself replay the spool**, so a disk-spooled tick
has no automatic path back into the Kafka topic in-order relative to ticks
published after it recovered — ordering after a Kafka outage is not
guaranteed by this code. `PublisherCircuitBreaker` opens after 50
consecutive failures, 10s recovery timeout, half-open canary before closing
(`publishing\circuitbreaker\PublisherCircuitBreaker.java:24-94`).

---

## 12. Database persistence

`VERIFIED_IN_SOURCE`

`TickBatchBuffer` defaults: batch size 1,000, queue capacity 65,536
(`persistence\batch\TickBatchBuffer.java:25-41`); `application.yml` confirms
`marketdata.buffer.batch-flush-size: 1000`, `flush-interval: 1000`ms
(`:111-114`). Flush is **both size-triggered** (`triggerAsyncFlush()` at
threshold) **and time-triggered** (scheduled flush at the configured
interval) — both mechanisms are present, not either/or
(`AsyncTimescaleBatchWriter` ~112-114, 166-171).

On a DB batch-write failure: primary write fails → secondary persistent
spool attempted → if that also fails, records are requeued into a **finite
emergency buffer** and fail-stop backpressure is activated (an exception is
thrown upstream); if even the emergency buffer can't hold them, the loss
risk is logged (`AsyncTimescaleBatchWriter.java` ~219-255;
`TickBatchBuffer.java` ~69-102). This is spool-then-requeue, not an
infinite retry loop, and has an explicit "we may be losing data" log path —
a materially useful signal for operators but not a guarantee against loss
under sustained DB outage.

TimescaleDB-specific hypertable maintenance exists:
`HypertableMaintenanceRepository` exposes `compressOlderChunks`/
`dropExpiredChunks` (`persistence\repository\HypertableMaintenanceRepository.java` ~24-59),
orchestrated by `HypertableLifecycleScheduler` (presence confirmed by file
listing; scheduler cadence not independently re-verified in this pass —
`DOCUMENTED_NOT_LIVE_VERIFIED` for exact cron cadence).

**Connection pool (Hikari, from `application.yml`):** `maximum-pool-size: 25`,
`minimum-idle: 10`, `connection-timeout: 5000ms`, `idle-timeout: 300000ms`,
`max-lifetime: 1200000ms` (`application.yml` ~7-28).

---

## 13. Health checks & metrics

`VERIFIED_IN_SOURCE`

`MarketDataCompositeHealthContributor` registers every injected
`SubsystemHealthIndicator` as a **named child** health contributor (Spring
Boot Actuator composite), rather than computing one rolled-up status
(`observability\health\MarketDataCompositeHealthContributor.java:14-37`).

| Indicator | Unhealthy condition |
|---|---|
| `ClockDriftHealthIndicator` | clock skew > 500ms |
| `FallbackSpoolHealthIndicator` | latest disk-spool write failed |
| `IngestionBufferHealthIndicator` | DOWN >95% utilization, DEGRADED >80% |
| `KafkaEgressHealthIndicator` | breaker OPEN → DOWN, HALF_OPEN → DEGRADED |
| `ProviderFreshnessHealthIndicator`* | enabled provider disconnected/unauthenticated/silent beyond threshold |
| `WebSocketLivenessHealthIndicator` | disconnected or packet silence beyond threshold |

(*already fixed by prior engagement, not re-litigated.)

**Gap:** no inspected health indicator keys off the canonical-id fallback
metric (`recordCanonicalIdFallback()`, §4/§11) or the dedup
`IllegalStateException`-on-capacity path (§7) — both are silent unless
someone is actively watching the raw Micrometer counters.

**Micrometer meter names confirmed in `MetricConstants.java`:**
`marketdata.pipeline.ticks.total`, `marketdata.pipeline.stage.latency`,
`marketdata.pipeline.e2e.latency`, `marketdata.pipeline.quality.drops`,
`marketdata.publishing.errors.total`, `marketdata.persistence.listener.events.total`,
`marketdata.persistence.db.inserted.total`
(`observability\metrics\MetricConstants.java:7-25`). `MicrometerPublishingMetrics`
(recently fixed, not re-litigated) separately registers
`marketdata.publishing.events.success/failed/dropped`,
`marketdata.publishing.latency`, plus fallback counters that are **not**
declared as named constants in `MetricConstants.java` — a minor
maintainability gap (duplicated/undeclared meter-name literals across
classes), not a functional defect.

---

## Final assessment — is live data, as implemented, sufficiently reliable for pricing/Greeks/intraday features?

**Answer: Partially — with specific, source-identified gaps that a
downstream pricing/Greeks/intraday-feature consumer must account for.**
`BLOCKED` for any claim about actual observed reliability in a running
system; the following is reasoned strictly from source code.

**What is solid, source-confirmed:**
- The binary decoder correctly discriminates all five Kite packet shapes by
  length and reads every documented field at the correct byte offset (§5);
  malformed/truncated frames fail safely (skip, don't crash the pipeline).
- Validation is multi-layered (price bounds, monotonic volume, spike
  confirmation, timestamp freshness, OI sanity) with critical/warning
  severities and quarantine-on-critical (§5/§6/§7 quality rules).
- Kafka partitioning does use the canonical instrument ID as documented,
  with a metered, non-silent fallback (§11), and persistence uses both
  size- and time-triggered batching with spool-on-failure rather than
  silent loss (§12).

**Concrete reliability gaps, source-grounded:**
1. **No live-tick gap recovery exists.** `GapDetectionService` backfills
   only 1-minute historical *candles* after a connection outage ≥1 minute;
   sub-minute outages are explicitly ignored, and no raw tick is ever
   replayed (§7). A downstream consumer computing intraday Greeks/features
   from ticks will have silent, unrecovered gaps for every disconnection
   under 60 seconds and will only ever see OHLC candle substitutes — not
   ticks — for longer ones. This is the single most consequential gap for
   tick-level pricing work.
2. **Subscriptions are fire-and-forget with no Kite-side ACK** (§3) —
   reconciliation can never detect that Kite silently dropped or rejected a
   subscribe request; a "subscribed" instrument in the local DB may not
   actually be streaming, and the only detection path is the unrelated
   `ProviderFreshnessHealthIndicator`/`WebSocketLivenessHealthIndicator`
   (connection-level, not per-instrument).
3. **No object pooling anywhere in the decode/normalize hot path** (§5/§10)
   — contradicts a stated low-GC-pressure design goal; under sustained high
   tick rates (e.g., full-depth packets with 10 depth-level allocations
   each) this is a real GC-pause risk that could itself manifest as
   intermittent processing latency spikes affecting time-sensitive feature
   calculations.
4. **Backpressure drops the newest tick, not the oldest** (§9) — under
   sustained overload the most recent (most relevant for live pricing) data
   is what gets discarded, the opposite of what many engineers would assume
   from a "ring buffer" name.
5. **Deduplication keys on millisecond-rounded price/volume/OI, not a
   sequence number** (§7) — a legitimate repeated-tick-at-same-price in a
   quiet market is indistinguishable from a true duplicate and will be
   dropped; this is a precision tradeoff that could matter for accurate
   tick-count-based volume/liquidity features.
6. **Canonical-ID partition-key consistency has a brief transition window**
   (§11) where a single instrument's ticks can key on the fallback token
   before mapping sync and the canonical ID after — a theoretical, not
   confirmed-observed, per-partition ordering inconsistency right at
   mapping-sync time.

**Verdict:** The pipeline is well-structured and defensively coded at each
individual stage (decode, validate, quarantine, persist, publish all have
explicit error handling), but it is **not** a tick-level guaranteed-delivery
system: there is no gap-replay for missed live ticks, no subscription ACK
verification, and no low-GC object reuse. For OHLC/candle-level downstream
consumption the gap-recovery path (historical candles) is a reasonable
safety net. For **tick-level Greeks/microstructure features that assume
every exchange tick was captured**, the current implementation does **not**
provide that guarantee, and this should be treated as a known, accepted
limitation rather than an oversight to silently work around downstream.

---

## Confidence & remaining unknowns

- `BLOCKED`: No live Kite WebSocket session, no running Kafka/TimescaleDB,
  no production metrics were available to this audit — every conclusion
  above is a static-analysis read of the current source tree, not a
  runtime-observed behavior.
- `INFERRED`: The frame-listener thread-safety concern (§1/§10) and the
  partition-key transition window (§11) are reasoned from code structure,
  not confirmed via a race reproduction.
- Not independently re-verified line-by-line in this pass: every file in
  `instrument.canonical.*` beyond the resolver chain actually exercised by
  the publish path, and the exact cron cadence of
  `HypertableLifecycleScheduler` — flagged as `DOCUMENTED_NOT_LIVE_VERIFIED`
  where cited.
