# Service 1 — Implementation and Live Data Status

This is a dated operational record. For current architecture and NIFTY-first readiness use the [release boundary](docs/01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary). Historical observations and command logs below retain their original scope.

**Verification snapshot:** 2026-11-11, approximately 11:42 IST. Runtime checks were read-only. No application was restarted or deployed, and no production data/configuration was changed.

## Summary

The source path now updates the existing `DynamicAtmOptionStrategy` immediately after a normalized tick passes quality validation, before candle aggregation, Kafka publication, or persistence-event dispatch. Previously, ATM spot updates occurred only inside `RedisQuoteCacheWriter`, reached through the persistence event listener after the Kafka publish call. A synchronous Kafka setup/publication exception could therefore prevent the spot update even though quality validation had passed. A focused regression test verifies the new order, including a synchronous Kafka failure.

This source change is **not deployed**. The running S1 container still exhibits the earlier null-`currentMode` reconciliation exception. Its active subscription state has only the four index benchmarks and no options. No live ATM option selection or live tick publication is verified.

## Verified execution path

1. `WebSocketFrameListener.onBinary` records transport activity and passes complete binary frames to `MarketDataIngestionService`.
2. `MarketDataIngestionServiceImpl.handleIncomingBinarySlice` queues the frame; `IngestionWorker.run` drains and decodes packets, then routes each `RawQuotePacket` through `KiteMarketDataAdapter`.
3. `KiteMarketDataAdapter.routeRawPacket` publishes the raw packet event. `NormalizationPipelineListener.onRawQuotePacketDecoded` calls `MarketDataNormalizationServiceImpl.normalizeAndRoute`.
4. The normalizer resolves instrument metadata, maps the quote, and runs quality validation. Failed normalization or a rejected/quarantined tick returns before ATM state is updated.
5. For a quality-passed tick, `DynamicAtmOptionStrategy.updateSpotPriceFromTick` now updates only the NIFTY 50 or NIFTY BANK underlying price, identified by instrument token. This happens before candle aggregation, Kafka publication, and persistence events. DB persistence and Kafka completion no longer gate this ATM spot update.
6. ATM targets are calculated by `DynamicAtmOptionStrategy.resolveTargets`, called by the existing scheduled `SubscriptionServiceImpl.executeReconciliation` path. It selects the nearest non-expired expiry from the active master and finds the closest listed strike; the active option chain supplies CE and PE instruments. The scheduled reconciliation interval is 30 seconds. Thus a quote updates the latest spot immediately, but it does not itself execute a WebSocket subscription change; target selection/dispatch happens on a reconciliation cycle.
7. `PersistenceEventListener` still updates the quote cache and queues tick persistence for quality-passed enriched events. It no longer owns the ATM spot update. The Kafka send is asynchronous; an asynchronous broker failure is reported by the publisher future, while a synchronous exception no longer blocks the ATM update.

Source references:

- `src/main/java/com/marketdata/connectivity/websocket/WebSocketFrameListener.java:71-81`
- `src/main/java/com/marketdata/ingestion/pipeline/IngestionWorker.java:55-62`
- `src/main/java/com/marketdata/ingestion/adapter/KiteMarketDataAdapter.java:21-24`
- `src/main/java/com/marketdata/normalization/service/NormalizationPipelineListener.java:16-19`
- `src/main/java/com/marketdata/normalization/service/MarketDataNormalizationServiceImpl.java:88-116`
- `src/main/java/com/marketdata/subscription/strategy/DynamicAtmOptionStrategy.java:40-120`
- `src/main/java/com/marketdata/subscription/service/SubscriptionServiceImpl.java:95-105,188-198`
- `src/main/java/com/marketdata/subscription/manager/SubscriptionLifecycleManager.java:45-64`
- `src/main/java/com/marketdata/persistence/writer/PersistenceEventListener.java:28-36`

### Reconnect, missing ticks, and rollover

- **Reconnect:** `WebSocketConnectionManagerImpl.connectConnection` calls `replayActiveSubscriptions` after a successful reconnect. Replay includes active, `PENDING_ADD`, and `DISPATCHED` records and sends subscribe plus mode commands. Source and existing `WebSocketConnectionManagerTest` cover dispatch replay; a post-fix live reconnect was not observed.
- **Missing ticks:** The dynamic strategy retains its last in-memory spot price without a timestamp/freshness limit. With no accepted index tick, it keeps using that last value; after process restart, the in-memory price is empty until a new accepted tick. This behavior and stale-price risk are not changed here.
- **ATM rollover:** A newer accepted index tick replaces the in-memory spot; the next scheduled reconciliation recomputes targets and the existing reconciler plans removals/additions. The strategy target rollover has a unit test. Live ATM rollover, broker dispatch acceptance, and the ordering/recovery of a real rollover remain unverified.
- **Expiry:** Active master expiry discovery may contain expired dates. The strategy filters dates earlier than `LocalDate.now()` and selects the nearest remaining date; its unit test verifies that expired candidates are ignored. Runtime discovery still exposes expired NIFTY expiry `2026-11-09`; the next listed NIFTY expiry is `2026-11-17`, and the next listed BANKNIFTY expiry is `2026-11-23`. Those are candidates, not live selections, because no option target was produced at runtime.

## Runtime evidence (read-only)

The running S1 container was inspected at approximately 11:42 IST:

| Signal | Observed value | Classification |
|---|---|---|
| WebSocket | `CONNECTED`; 2,396 frames, 8,129 bytes, 0 reconnects; heartbeat recent; not stalled | LIVE RUNTIME VERIFIED — transport only |
| Subscriptions | 4 `DISPATCHED` full-mode benchmark records: NIFTY 50 token `256265`, NIFTY BANK token `260105`, NIFTY FIN SERVICE token `257801`, INDIA VIX token `264969` | LIVE RUNTIME VERIFIED — local records only; no broker acknowledgement evidence |
| Option subscriptions | None | LIVE RUNTIME VERIFIED |
| Active master | Version 1, activated 2026-11-08, 121,085 instruments and 97,517 derivatives | LIVE RUNTIME VERIFIED — active runtime API |
| Decoded packet counter | 55 | LIVE RUNTIME VERIFIED — no instrument identity or tick payload exposed |
| Quality-passed / quarantined | 0 / 0 | LIVE RUNTIME VERIFIED — no accepted or quarantined normalized tick observed |
| Kafka publication success / failure counters | 0 / 0 | LIVE RUNTIME VERIFIED |
| `marketdata.ticks.normalized` | All 16 partition offsets at 0 | LIVE RUNTIME VERIFIED |
| Latest reconciliation logs | Repeated plans `Add: 3, Remove: 4`, followed by `NullPointerException` on null `SubscriptionRecord.currentMode().name()` | LIVE RUNTIME VERIFIED — currently running container has not received the source fix |

The current WebSocket connection and `DISPATCHED` records do not establish that the instruments are still subscribed at Kite or that any market quote reached normalization. No option expiry/strike/type/token was selected at runtime, and no live option tick, database tick row, or Kafka event was available to trace. This does not satisfy the requested ten-minute, six-instrument market-data acceptance test.

## Verification matrix

| Acceptance item | Result | Evidence |
|---|---|---|
| WebSocket frame callback reaches ingestion queue | SOURCE VERIFIED | `WebSocketFrameListener`, `MarketDataIngestionServiceImpl`, and `IngestionWorker` source path |
| Decoded packet reaches normalization event | SOURCE VERIFIED | `IngestionWorker` → `KiteMarketDataAdapter` → `NormalizationPipelineListener` |
| Every received frame/decoded packet is a valid NIFTY/BANKNIFTY quote | NOT VERIFIED | Frame and packet counters lack instrument-level identity; malformed, unknown, normalized-failing, and quality-rejected paths can stop it |
| Accepted NIFTY/BANKNIFTY index tick updates ATM spot before Kafka/DB | TEST VERIFIED | `MarketDataNormalizationServiceImplTest` checks call order and synchronous Kafka failure; `DynamicAtmOptionStrategyTest` checks both index tokens |
| ATM option CE/PE targets and spot rollover | TEST VERIFIED | `DynamicAtmOptionStrategyTest` checks nearest valid expiry, both option types, and target rollover |
| Reconnect subscription replay | TEST VERIFIED | `WebSocketConnectionManagerTest` (3 tests); source replays active, pending-add, and dispatched records |
| Live NIFTY/BANKNIFTY ATM selection and subscription dispatch | NOT VERIFIED | Runtime has no option subscriptions and reconciliation is failing |
| Live tick normalization, quality, persistence, Kafka publication | NOT VERIFIED | Passed/quarantined/publish counters are 0; normalized Kafka topic offsets are 0 |
| Complete ten-minute live trace and independent price cross-check | NOT VERIFIED | No instrument-level samples or exchange timestamps available |

## Tests and changes

Full S1 Maven suite, using isolated loopback TimescaleDB and Redis test containers: **52 tests, 52 passed, 0 failed, 0 errors, 0 skipped**. Targeted ATM, normalization, subscription reconciler, and reconnect tests: **8 tests, 8 passed**. The temporary test containers were stopped after the run. This is test evidence, not live-feed evidence.

Changed files:

- `src/main/java/com/marketdata/normalization/service/MarketDataNormalizationServiceImpl.java` — update ATM spot immediately after quality acceptance and before downstream calls.
- `src/main/java/com/marketdata/subscription/strategy/DynamicAtmOptionStrategy.java` — map accepted normalized NIFTY/BANKNIFTY index ticks to the existing spot state.
- `src/main/java/com/marketdata/persistence/writer/RedisQuoteCacheWriter.java` — remove the persistence/cache-owned ATM update to avoid duplicate ownership.
- `src/test/java/com/marketdata/normalization/service/MarketDataNormalizationServiceImplTest.java` — assert valid tick update ordering and behavior when Kafka publication throws synchronously.
- `src/test/java/com/marketdata/subscription/strategy/DynamicAtmOptionStrategyTest.java` — cover expiry filtering, CE/PE selection, and ATM rollover.

## Remaining blockers

1. The source fix is not deployed. The running application still repeatedly fails subscription reconciliation on null `currentMode`, and the current desired option subscriptions are absent. Deployment/restart is not authorized and was not performed.
2. Live quote payload identity, exchange timestamps, quality acceptance, database rows, and Kafka events need a bounded actual-market trace after an approved rollout.
3. The active runtime master is dated 2026-11-08 and its expiry endpoint includes a past expiry. The selector filters the past date, but a fresh master and live selected contract identity remain unverified.
4. Missing-tick freshness remains unbounded in the in-memory spot cache; stale ATM subscription retention has not been made into a timed expiry policy.

## Execution update — 2026-11-11 12:17 IST

The current running container was rechecked read-only during NSE market hours. It is still running image `sha256:d05eddd6a1de34a78e9264b74f65ac295758b2131fde5ff08c2648917be08496` (created 2026-11-10), while the corrected source built successfully as image `sha256:43c769d196ebcec91c054d168c936af3e5a2f05969438cf9e264f2961e8822b5` (created 2026-11-11 06:35 UTC). No container was restarted.

The authenticated, read-only subscription API still reports only NIFTY 50 `256265`, NIFTY BANK `260105`, NIFTY FIN SERVICE `257801`, and INDIA VIX `264969`, all local `DISPATCHED`/FULL records; no option is present. Recent runtime logs continue to plan `Add: 3, Remove: 4`, issue an unsubscribe for four tokens, then fail with the null `currentMode().name()` NPE. The runtime `/actuator/health` is HTTP 503 and `/actuator/health/readiness` plus `/actuator/health/liveness` are HTTP 404. Kafka's 16 `marketdata.ticks.normalized` partition end offsets remain 0. These results confirm the built source fix is not yet running and no live index/option tick or Kafka publication is evidenced.

The complete S1 Maven suite was rerun against disposable loopback-only TimescaleDB and Redis containers: **53 tests, 53 passed, 0 failed, 0 errors, 0 skipped**. Both disposable containers were stopped. S1 image build succeeded. Deployment remains unapproved; restarting S1 interrupts the Kite WebSocket and requires reconnect/resubscription.

## Execution update - 2026-11-11 12:31 IST

The approved earlier rollout did deploy S1 image `sha256:43c769d196ebcec91c054d168c936af3e5a2f05969438cf9e264f2961e8822b5`. Its current logs then exposed a separate partial-quote failure: `MemoryBoundedTickDeduplicator.computeFastSignature` unboxed nullable `totalVolume` before quality validation. Readiness is still HTTP 503 on that running image.

The source fix now preserves null-vs-present values in the dedup signature, skips volume/OI comparisons when those fields are absent, and carries forward last-known volume/OI state for partial ticks. The regression test exercises LTP-only ticks before and after a complete quote and confirms a later decreasing volume is still rejected. Changed files:

- `src/main/java/com/marketdata/quality/deduplication/MemoryBoundedTickDeduplicator.java`
- `src/main/java/com/marketdata/quality/rule/MonotonicVolumeRule.java`
- `src/main/java/com/marketdata/quality/rule/OpenInterestSanityRule.java`
- `src/main/java/com/marketdata/quality/validator/MarketDataQualityValidatorImpl.java`
- `src/test/java/com/marketdata/quality/validator/MarketDataQualityValidatorPartialQuoteTest.java`

Verification: the focused regression test passed (1/1). The full S1 Maven suite passed (53 tests, 0 failures, 0 errors, 1 skipped). A new S1 image was built as `sha256:5da8027115cc586725a41a4269813608d8f378f454db6fea2c5eb17f11152889`, created 2026-11-11 07:00:53 UTC. It has **not** been deployed: the running container remains on `sha256:43c769d196ebcec91c054d168c936af3e5a2f05969438cf9e264f2961e8822b5`. Readiness on the running container returned HTTP 503 with `{"status":"DOWN"}`. This is SOURCE VERIFIED and TEST VERIFIED only; live ingestion after the fix remains NOT VERIFIED. Restarting S1 interrupts the Kite WebSocket and requires reconnect/resubscription, so a fresh approval is required before replacing the running application container.

## Follow-up execution update - 2026-11-11 12:38 IST

The user approved an application-only S1 restart, and image `5da802...` was deployed. Runtime then confirmed WebSocket `WS_CONN_0` CONNECTED, 164 frames received, heartbeat current, and reconciliation stable (`Add: 0, Remove: 0`). The read-only subscription API showed NIFTY/BANKNIFTY option records after ATM target creation, but they were only local `DISPATCHED` records and not broker-acknowledgement proof. Readiness remained HTTP 503.

Live logs exposed two additional nullable-field failures after quality validation: `CheckpointManagerImpl.recordTickProgress` passed null volume/OI to primitive checkpoint fields, and `CandleCorrectionEngine.handleLateArrivingTick` unboxed null OI on late ticks. Both paths now preserve existing checkpoint/candle state when those optional fields are absent. Added regressions in `CheckpointManagerImplTest` and `CandleCorrectionEngineTest`; together with the quality regression, all 3 focused tests passed. The full S1 Maven suite passed: **55 tests, 0 failures, 0 errors, 1 skipped**.

The corrected follow-up image built successfully as `sha256:f52f6f322298566312c66338751af378de0fd8603d5ffe92d5fedb0cf6805b51`, created 2026-11-11 07:07:22 UTC. It is not deployed; the running container is still on `sha256:5da8027115cc586725a41a4269813608d8f378f454db6fea2c5eb17f11152889` and continues to log the now-fixed checkpoint NPE. The normalized Kafka topic has non-zero offsets on partitions 0, 3, and 5, but this update has not established record identity or downstream S2 processing. The new image needs another approved S1 application restart; no database, Redis, Kafka containers, volumes, data, or offsets need to change.

## Live-path and follow-up execution update - 2026-11-11 12:59 IST

The user approved deployment of `f52f6f...`; the running S1 container now uses that image. Read-only evidence from its live run:

- The authenticated subscription API and Kafka records confirm NIFTY spot `25272.90` (token `256265`) and BANKNIFTY spot `60938.20` (token `260105`) reached normalized publication. Both index packets had `timestampSource=MISSING` and null exchange timestamps; local ingress timestamps were present.
- Active-master expiry lookup returned NIFTY `2026-11-17` and BANKNIFTY `2026-11-23` as the nearest non-expired expiries. Local dispatched ATM targets were NIFTY 25,300 CE/PE tokens `11622914`/`11623170` and BANKNIFTY 61,000 CE/PE tokens `15957762`/`15958018`.
- Actual `marketdata.ticks.normalized` records for all four target option tokens were read from Kafka at approximately `07:14:53-07:14:58Z`, confirming packets reached S1 for those targets; this is stronger than local `DISPATCHED` state but does not independently prove Kite's subscribe acknowledgement.
- Reconnect replay initially restored 87 local subscriptions; reconciliation removed stale options while spot state was not yet warm, then added the selected option band. Subsequent reconciliation reported no changes. This transient startup behavior is observed; no repeated plan was observed in the captured interval.
- A quality-DLQ record for BANKNIFTY option token `15950338` had cumulative volume `234660` against prior accepted `234690` at the same exchange-second timestamp. The validator correctly quarantined the decreasing volume; no validation rule was weakened.
- At minute boundaries, logs showed late tick handling trying to correct candles that were still in the active in-memory bucket but not yet persisted. The source branch compared against the wall-clock minute before checking active buckets, causing these valid late-arriving ticks to miss candle aggregation and emit repeated errors.
- Readiness remained HTTP 503 despite healthy Docker PostgreSQL/Redis/Kafka containers. The WebSocket status API reported CONNECTED with frames/heartbeat, while `marketdata.websocket.connected` metric remained `0`; readiness's WebSocket health indicator therefore remained down.

The candle path now updates an existing, still-open prior-minute bucket before falling back to persisted-candle correction; a closed-bucket race returns to the late-tick handler. The connection manager also refreshes WebSocket liveness immediately after successful connection completion, in addition to its connection-state event listener. Regressions cover the active previous-minute bucket and the successful-connect health signal.

Changed in this follow-up:

- `src/main/java/com/marketdata/candle/aggregator/InMemoryCandleAggregator.java`
- `src/main/java/com/marketdata/candle/model/MutableCandleBucket.java`
- `src/main/java/com/marketdata/connectivity/manager/WebSocketConnectionManagerImpl.java`
- `src/test/java/com/marketdata/candle/aggregator/InMemoryCandleAggregatorTest.java`
- `src/test/java/com/marketdata/connectivity/manager/WebSocketConnectionManagerTest.java`

Verification: focused candle/null regressions passed; full S1 Maven suite passed **56 tests, 0 failures, 0 errors, 1 skipped**. Image `sha256:8784ec8832fe86e94a4e12f45c4ca6a387a1d626b3a2f2557ebc9ee0ff47e952` built at `2026-11-11T07:27:43Z`; it is **not deployed**. The running container remains on `sha256:f52f6f322298566312c66338751af378de0fd8603d5ffe92d5fedb0cf6805b51`, readiness is still DOWN, and minute-boundary candle errors are from that older image. The source/test fixes are not live verified. Deploying the candidate requires another approved S1 application-only restart; the Kite stream will briefly reconnect, while databases, Kafka, Redis, volumes, data, and offsets remain untouched.

## Clock-skew correction execution update — 2026-11-11 09:45 UTC

The S1 clock/timestamp correction is now validated in source and by automated tests:

- `HighResolutionNanoClock` resynchronizes its monotonic-derived anchor when system wall time diverges by more than 100 ms.
- `ExchangeTimestampNormalizer` uses the ingress instant for exchange timestamps beyond the configured future-skew tolerance and retains `CLAMPED_SKEW` provenance.
- Focused command `mvn -q '-Dtest=HighResolutionNanoClockTest,DefaultTickNormalizationMapperTest' test` exited successfully.
- Full S1 command `mvn -q test` exited successfully: **59 tests, 0 failures, 0 errors, 1 skipped**.
- Candidate image `market-data-service:timestamp-fix-candidate-20261111` built successfully: `sha256:fbe0a8f05d52eee5ba9345d99e625b8d89a195a6267e0897ac3499333bce5c91`, created `2026-11-11T09:44:56Z`.

The candidate is not deployed. The running S1 container still uses `sha256:8784ec8832fe86e94a4e12f45c4ca6a387a1d626b3a2f2557ebc9ee0ff47e952`. Read-only runtime checks at approximately 09:45 UTC showed WebSocket connected gauge `1`, 12,634 received frames, 87 active local subscriptions, 133 successful reconciliations, and 0 reconciliation failures. However, the last frame and last quality-passed tick timestamps were `2026-11-11T09:19:44Z`, approximately 26 minutes before the check; thus the connected gauge is not proof of a currently flowing feed. Readiness is HTTP 503 while liveness is UP. The underlying readiness contributor details are not exposed, so the exact reason for readiness DOWN is not established by this check.

A second read-only sample at 15:21 IST (09:51 UTC) showed no change in frame count (`12,634`), passed-quality count (`284,382`), or last-frame timestamp across three samples five seconds apart. The WebSocket remained marked connected and its reconnect counter remained `0`. Source inspection confirms the health monitor's watchdog audits transport heartbeat every two seconds; ping/pong activity can therefore keep the transport connected without new binary market-data frames. The packet-based feed health becomes DOWN after 15 seconds of packet silence, consistent with the aggregate readiness failure, but contributor detail is hidden and sole causation is not proven. The authenticated connectivity API returned HTTP 403 to the unauthenticated read-only request; no credentials were read or exposed.

**Classification:** source correction SOURCE VERIFIED; focused and full Maven suites TEST VERIFIED; candidate image BUILT; timestamp correction and fresh live-feed recovery NOT VERIFIED at runtime. S2 readiness was HTTP 200/UP on its current runtime image. No service was restarted, deployed, or otherwise modified; no database, Redis, Kafka topic/offset, volume, production record, or configuration was changed.

Deployment remains approval-gated. Recreating only S1 will interrupt Kite streaming and require WebSocket reconnection and subscription reconciliation. The prepared candidate tag is distinct from `market-data-service:latest`; no deployment action has been taken.

## Approved post-close deployment and runtime verification — 2026-11-11 16:08 IST

The user approved an S1-only restart after the regular session. At 15:38 IST, the candidate was tagged as `market-data-service:latest` and Compose recreated only `app` with `--no-deps --force-recreate --no-build`. The running S1 image is `sha256:fbe0a8f05d52eee5ba9345d99e625b8d89a195a6267e0897ac3499333bce5c91`. S2, Kafka, PostgreSQL, and Redis container image IDs and start times were unchanged; no volumes, offsets, or configuration were changed.

After approximately 30 minutes:

- S1 readiness and liveness both returned HTTP 200 / UP.
- WebSocket connected gauge was `1`; frames received `4,715`; latest frame timestamp `2026-11-11T10:38:57Z`; reconnect counter `0`.
- Quality-passed ticks: `6,374`; quarantined ticks: `12`; Kafka publishing successes: `6,625`; failures: `0`.
- Active local subscriptions: `87`; reconciliation successes: `36`; failures: `0`. Seventeen recent reconciliation log entries showed `Add: 0, Remove: 0, ModeChanges: 0`; no S1 errors were logged in the last ten minutes.
- Active-master ATM subscription records were NIFTY expiry `2026-11-17`, strike `25300`, CE/PE tokens `11622914`/`11623170`; BANKNIFTY expiry `2026-11-23`, strike `61000`, CE/PE tokens `15957762`/`15958018`. Local status remained `DISPATCHED`/FULL. Actual normalized-topic records after restart were found for both index tokens (`256265` LTP `25255.05`; `260105` LTP `60792.40`) and all four selected option tokens. The option events had exchange timestamps equal to or slightly behind ingress time and `timestampSource=EXCHANGE_WIRE`; index packets correctly used `timestampSource=MISSING`.

The post-restart Kafka records and WebSocket frames are real runtime payloads, but were observed after regular market close. They verify reconnect, packet ingestion, target option data arrival, timestamp ordering, and normalized publication outside the session; they do **not** establish regular-session live-market behavior or broker subscription acknowledgement. The active-subscription rows still say `DISPATCHED`, not `ACTIVE`. The clock-clamp branch itself was not needed by these correctly ordered samples.

**Classification:** source correction SOURCE VERIFIED; focused and full S1 Maven suites TEST VERIFIED; deployed image identity and readiness LIVE RUNTIME VERIFIED; post-close index/option packets and normalized Kafka records LIVE RUNTIME VERIFIED; regular-session live-market/10-minute session observation NOT VERIFIED; explicit broker acknowledgement NOT VERIFIED. No synthetic E2E is claimed here.

At 16:21 IST, after the market session, readiness had returned to HTTP 503 while liveness remained HTTP 200 / UP. The WebSocket connected gauge remained `1`, but the last binary frame was `2026-11-11T10:41:43Z` (about ten minutes earlier) and the last quality-passed tick was `2026-11-11T10:13:24Z` (about 38 minutes earlier). This is consistent with the packet-silence health threshold outside market hours; readiness contributor details are not exposed, so the sole cause is not asserted. Regular-session freshness still requires verification.

## Quality state concurrency candidate - 2026-11-12

**Source and unit verified, not deployed.** Deterministic isolated tests reproduced concurrent same-token rule evaluation and a rejected tick being treated as an accepted duplicate on retransmission. Quality validation now serializes state and deduplication transitions using bounded lock stripes; rejected ticks do not update the accepted deduplication signature. Older ingress timestamps and older reliable wire exchange timestamps are quarantined as `OUT_OF_ORDER_TICK`; the exchange watermark is retained across missing/fallback sources. Exchange and ingress clocks are not directly compared. The existing volume rule remains unchanged. Quarantine DLQ publication remains per event, while warning diagnostics are sampled at most once per minute per critical violation type and existing low-cardinality violation counters remain active.

Offline S1 test suite: 72 tests passed, with the full application-context and disposable PostgreSQL integration tests excluded. No running service or shared infrastructure was restarted or modified. The candidate has not been built into or deployed as a Docker image; its effect on live traffic remains unverified.

**Limitations:** S1 assigns `systemIngressTimestamp` during normalization rather than at socket receipt, and messages without a reliable exchange timestamp have no proven broker-event ordering; this change cannot establish ordering for every mixed or missing-timestamp case. Quality state remains keyed by token: the normalized tick does not carry the resolved instrument identity or master version. Session reset and token reuse semantics remain unresolved, and lower cumulative volume is still rejected across session boundaries. No evidence establishes that the reproduced race caused the historical negative-volume quarantines. Regular-session validation, identity/version design, and trustworthy ingress ordering are still required before claiming that live issue fixed.

## Quality identity and isolated persistence investigation - 2026-11-12

**Verified:** The instrument resolver atomically replaces its lookup snapshot and can resolve the same token to a different instrument after a master reload. A master refresh can also assign a new version to the same instrument. The normalizer has the resolved instrument, but the quality validator receives only the normalized tick and source; its state and deduplication are keyed by token. Characterization tests show that a reused token retains the old volume baseline: a lower value is rejected, while a higher value is accepted without the validator being able to detect the identity change. A same-instrument version change also retains the baseline. These tests describe current behavior, not an identity-safety fix.

**Investigated, unresolved:** A safe identity transition must account for exchange and canonical contract identity, master reloads and older in-flight observations; blindly clearing a baseline could accept an unsafe decrease, while blocking all version changes could halt ordinary master refreshes. Neither transition policy nor a reliable reset signal has been established. A new IST date alone does not establish a legitimate cumulative-volume reset; lower volume remains quarantined across date boundaries, including with missing exchange time. The reliable exchange watermark is retained when a clamped timestamp intervenes. Normalization-time ingress is not proven broker-arrival order, and mixed/missing timestamp domains do not establish event ordering.

The 1,024 lock stripes are bounded and do not leak per-token locks. The quality-state and deduplication maps themselves have no eviction or hard bound. Evicting their entries without durable baselines could weaken volume validation; no unsafe eviction or reset was introduced. Identity-safe transitions, bounded fail-closed admission/lifecycle and legitimate session reset remain **not implemented**.

**Implemented and tested:** `src/test/java/com/marketdata/instrument/resolver/InMemoryInstrumentResolverIdentityTest.java` characterizes token reuse and master refresh; `src/test/java/com/marketdata/quality/validator/MarketDataQualityStateConcurrencyTest.java` adds master-refresh/token-reuse characterization and missing/clamped timestamp session tests. `src/test/java/com/marketdata/persistence/repository/JdbcTimescaleTickRepositoryIntegrationTest.java` supports an explicitly supplied loopback disposable PostgreSQL port and corrects its fixture for the V9 aggregate order-quantity columns; both quantities are checked on readback. No production identity or session behavior was changed.

The command `mvnw.cmd -o -q "-Dtest=*,!JdbcTimescaleTickRepositoryIntegrationTest,!MarketDataServiceApplicationTests" test` passed **78 tests, 0 failures, 0 errors, 0 skipped** across 37 fresh reports; the two excluded classes are not included in that count. The repository integration test separately passed **1 test, 0 failures, 0 errors, 0 skipped** against an isolated disposable PostgreSQL container with a loopback-published port and temporary storage. Testcontainers could not negotiate the installed Docker API, so the explicit loopback test path was used; the disposable container and network were removed. The first attempt exposed the obsolete fixture schema, which was corrected before the successful run.

**Not executed:** The full application-context test was not run: its database and Redis overrides and embedded Kafka do not disable Kite connection startup, instrument-master cold synchronization, recovery startup, scheduled jobs or default spool paths. A genuinely network- and filesystem-isolated context with those integrations safely controlled is still needed. Existing services were not restarted or deployed, and shared infrastructure was not modified. The historical 124,653 negative-volume quarantines remain **investigated, unresolved**; identifying their cause and validating any future correction require live evidence.

## Quality identity and bounded admission candidate - 2026-11-12

**Implemented and tested, not deployed:** Normalization now passes its resolved `Instrument` to quality validation without changing the published Kafka tick or envelope. Validation requires an active instrument with matching token, nonblank exchange/segment/symbol and a master version. The accepted token binding includes exchange, segment, trading symbol, instrument type and exchange token; a different binding is quarantined before deduplication. A version-only refresh retains the accepted volume and timestamp state. A fair resolver read/write lock keeps the snapshot fixed through validation; an instrument resolved before a snapshot swap is quarantined if it no longer matches the current snapshot. The legacy two-argument validator call now fails closed because it has no identity.

**Memory behavior:** `marketdata.quality.max-tracked-instruments` defaults to 262,144 and must be positive. Quality state has at most that many admitted or reserved token slots; its accepted baselines are never evicted on master removal, version refresh or time passage. The deduplication signature cache independently enforces the same configured entry limit; synchronization still uses 1,024 fixed lock stripes. A new token at capacity is quarantined with `QUALITY_STATE_CAPACITY_EXCEEDED`; transient in-flight reservations may also cause conservative capacity rejection. Existing tokens retain their baselines. This bounds entry counts, not exact JVM bytes; object/string sizes and in-flight work still affect memory. Process restart loses in-memory baselines and signatures: durable restoration, safe reclamation and a supported operational transition for a reused token remain **not implemented**. Once a token is bound to an identity, a different identity is quarantined until process state is rebuilt by an explicitly designed recovery procedure; no automatic clearing is provided.

**Remaining identity and session risks:** The canonical `Instrument` does not itself include the derivative expiry and strike carried separately in `DerivativeContract`. The binding relies on the master-provided trading symbol, type and other instrument fields and cannot prove identity when those fields are reused or incomplete. A raw packet captured before a master swap but first resolved after it carries no snapshot identity, so its original contract cannot be proven. The calendar describes trading windows and special sessions but does not confirm a cumulative-volume reset; lower volume is still rejected across dates. Ingress time is assigned at normalization rather than socket receipt. Snapshot locking and the larger identity state also require throughput and reload-contention measurement before deployment.

Changed production files: `src/main/java/com/marketdata/instrument/resolver/InstrumentResolver.java`, `src/main/java/com/marketdata/instrument/resolver/InMemoryInstrumentResolver.java`, `src/main/java/com/marketdata/normalization/service/MarketDataNormalizationServiceImpl.java`, `src/main/java/com/marketdata/quality/validator/MarketDataQualityValidator.java`, `src/main/java/com/marketdata/quality/validator/MarketDataQualityValidatorImpl.java`, `src/main/java/com/marketdata/quality/deduplication/MemoryBoundedTickDeduplicator.java`, and `src/main/java/com/marketdata/quality/model/QualityViolationType.java`. Test changes are in `src/test/java/com/marketdata/instrument/resolver/InMemoryInstrumentResolverIdentityTest.java`, `src/test/java/com/marketdata/normalization/service/MarketDataNormalizationServiceImplTest.java`, `src/test/java/com/marketdata/quality/validator/MarketDataQualityStateConcurrencyTest.java`, and `src/test/java/com/marketdata/quality/validator/MarketDataQualityValidatorPartialQuoteTest.java`.

The offline command `mvnw.cmd -o -q "-Dtest=*,!JdbcTimescaleTickRepositoryIntegrationTest,!MarketDataServiceApplicationTests" test` passed **85 tests, 0 failures, 0 errors, 0 skipped** across 37 reports. This includes 3 resolver identity/snapshot tests, 2 normalization tests, 19 quality concurrency/identity/lifecycle tests, and 1 partial-quote test. A separate disposable loopback PostgreSQL run of `JdbcTimescaleTickRepositoryIntegrationTest` passed **1 test, 0 failures, 0 errors, 0 skipped**; its temporary container and dedicated network were removed. The full application-context test remains **not implemented for safe isolation and not run**: the existing context can execute Kite/master startup, recovery, scheduled work and shared spool paths despite database and Redis overrides. No production service or shared infrastructure was restarted or changed.

The historical 124,653 negative-volume violations remain **investigated, unresolved**. No live root cause or fix is claimed. Before deployment, complete the isolated full-context test, resolve restart/reclamation and raw-packet identity gaps, assess capacity/locking performance and perform an approved regular-session validation. Rollback requires reverting the undeployed source/configuration candidate and deploying a previously approved image; any service restart requires separate approval.

## Distributed tracing inspection

The current source candidate starts a numeric trace at normalization entry,
puts it in event metadata, and attaches `trace-id` plus W3C `traceparent`
headers to Kafka publications. S1 uses JSON Lines stdout/file encoders and a
host bind mount. Compilation and focused encoder/normalization/publishing/Kafka
tests passed (8 tests, 0 failures); Compose configuration validated. No container
was restarted or deployed, and file rotation or an end-to-end S1-to-S2-to-S3
trace has not been demonstrated. See the S2
`LOG-FILE-STORAGE-AND-RETENTION.md` for the shared design and limitations.
