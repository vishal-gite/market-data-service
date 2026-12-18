# BSS-01R broker-free recovery review

The review started from S1 `b2afde863e05caab446f0c374be8095b63800922` and BSS `70ead3df63815988b2f3527d5d2d55c24f78af37`. All 15 original evidence checksums matched before the new disposable project started. The original fixture and release evidence remain retained. [S1 review PR](https://github.com/vishal-gite/market-data-service/pull/1) · [BSS-01 evidence](https://github.com/vishal-gite/broker-session-service/tree/main/verification/evidence/2026-12-18)

| Finding | Disposition |
| --- | --- |
| Terminal error held the local transport entry | **Confirmed and fixed.** Java can report a terminal `onError` or a synthetic 1006 close without a peer Close frame. S1 retires that transport from active use and keeps its slot charged. A separately allocated spare permits replacement. [Java 21 listener contract](https://docs.oracle.com/en/java/javase/21/docs/api/java.net.http/java/net/http/WebSocket.Listener.html) · [OpenJDK EOF handling](https://github.com/openjdk/jdk21u/blob/master/src/java.net.http/share/classes/jdk/internal/net/http/websocket/WebSocketImpl.java) |
| Late close could never clear the earlier timeout | **Confirmed and fixed.** The bounded wait uses a separate future. A stalled socket that later sends a peer Close returns its charge, even after local retirement. The replacement stays fenced from old callbacks and frame data. |
| A newer generation or resumed session could be skipped | **Confirmed and fixed.** The manager records a generation after starting that connection's operation. The watchdog revisits the latest generation after older handshakes and suspension close requests settle. Concurrent requests share the in-flight operation. Shutdown and loss of the gateway fence suppress follow-up and replay. |
| Sentinel retried after an ambiguous upgrade | **Confirmed in the original contract fixture and fixed there.** A truncated response and an invalid 101 now fence its allocation. A complete refusal allows a retry. A valid fixture response still connects. |
| BSS server review | **Pass within mock scope.** Source inspection checked the owner-only intent, documented callback correlation echo, identity binding, durable generation publication, generation-scoped validation and revocation, typed provider errors, TLS and route authorization, encrypted storage, and exact process-fence release. The review matched these paths to retained callback, persistence-fault, wrong-identity, stale-validation, outage, restart and crash evidence. BSS Java and its migration are unchanged. [Private BSS review](https://github.com/vishal-gite/broker-session-service/blob/main/docs/RECOVERY_REVIEW.md) |
| Gateway replacement and Maven instructions | **Confirmed and fixed.** The gateway runbook now directs owner operations to BSS and documents each of the two separate claims. The data-lake Maven command uses its standalone POM. |

## Packaged acceptance

The fixture used three independent processes, real disposable Kafka and TimescaleDB, and a controllable mock on an internal Docker network. The recovery profile gave MBDC two slots for one active socket and one possible unconfirmed transport. Sentinel had one slot. The combined Kite API-key ceiling remained three. [Kite WebSocket limits](https://kite.trade/docs/connect/v3/websocket/)

| Check | Result |
| --- | --- |
| 1. Shared login | **Pass.** The initial callback committed generation 1. Its duplicate returned the same outcome and the exchange counter remained one. |
| 2. Independent WebSockets | **Pass.** Consumers shared the session and broker generation with distinct socket IDs and separate subscriptions. |
| 3. Abrupt failure | **Pass.** A targeted TCP reset retired S1's connection. S1 used its reserved second slot and restored subscriptions without a restart. Sentinel retained its socket. |
| 4. Stalled close and late acknowledgement | **Pass.** A silent S1 socket timed out. Both MBDC slots remained charged, so no replacement opened until the delayed peer Close arrived. |
| 5. Rotation and suspension races | **Pass.** The mock held an old upgrade during generation 2 discovery. That socket sent zero subscriptions. The next rotation reached generation 3 while the suspension close was pending. Each usable generation restored its restricted subscriptions. Java gate tests also covered concurrent requests, shutdown and loss of ownership. |
| 6. Fresh normalized records | **Pass.** Five accepted records matched in Kafka and TimescaleDB by token, price and canonical instrument ID. One of seven S1 offers had no subscribed socket during the reset. A second was written to the retired socket and rejected. |
| 7. Independent Sentinel delivery | **Pass.** Sentinel received all seven of its offers, including during S1-only faults, and followed shared session rotations independently. |
| 8. Allocation and shutdown | **Pass.** The mock saw a peak of two sockets and zero over-budget requests. A competing process received 409 and an unauthenticated claim received 401. Shutdown left the exact S1 process claim held for its unconfirmed transport and Sentinel continued. |
| 9. Historical and restricted behavior | **Pass.** A historical request used the current broker generation and the job persisted one candle. Restricted S1 subscriptions stayed within the manifest. The unpinned BANKNIFTY subscription request was denied and never reached the mock. |
| 10. Single session owner | **Pass.** Runtime mappings and beans showed the BSS consumer and no S1 Kite issuer or fallback. V4 and the inert legacy table were retained. The mock received zero prohibited requests and zero broker logout requests. |

The S1 regression suite discovered 931 tests, passed 930 and skipped the opt-in standalone application context test. The packaged run verified full S1 startup. The seven added recovery tests had five failures on the published S1 baseline and passed after the fix. BSS Maven passed 3 of 3 and the final Sentinel fixture tests passed 4 of 4. The retained Flink test run applies to the unchanged module. The evidence package records interrupted attempts and exact test populations. [Commands and checksummed evidence](https://github.com/vishal-gite/broker-session-service/tree/main/verification/evidence/2026-12-18-recovery)

The recovery run used a mock broker. The later BSS-01L run verified an owner-completed Kite callback and live S1 delivery on the pinned cohort. Kafka power-loss durability, quote latency and downstream authority remain release gates. [Live connectivity report](BSS_LIVE_VERIFICATION.md) · [Current release boundary](../01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary)

The [BSS-01L preflight](BSS_LIVE_PREFLIGHT.md) verified the loopback TLS and callback path and S1 waiting for BSS authentication in a fresh namespace.
