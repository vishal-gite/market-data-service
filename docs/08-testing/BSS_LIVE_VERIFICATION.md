# BSS-01L live connectivity verification

**LIVE CONNECTIVITY VERIFIED — NO OBSERVED S1 REGRESSION.** On 18 December 2026, one owner-completed Kite login through BSS supplied one S1 market-data WebSocket. All 32 pinned instruments delivered real observations during the nine-minute window from 12:03:00 through 12:12:00 IST, excluding the end instant. The gateway published and persisted the same 19,411 accepted identities. [S1 PR #1](https://github.com/vishal-gite/market-data-service/pull/1)

| Component | Tested application revision |
| --- | --- |
| Broker Session Service | `262ff301cb42f79fbd3e12494f56ce6cd3cbd65c` |
| Market Broker Data Cluster (S1) | `c8bdbbdc230139776f937e9f690af272dd237f43` |

The published S1 PR head when testing began was `20ce07cf289d105ae3a2830cd84bea13d4977b03`, two documentation changes ahead of the tested application. The isolated run reused the verified packages and the broker-free BSS-01 and BSS-01R regressions. All 18 original acceptance criteria were cross-checked against the retained records. All 15 extraction and 12 recovery evidence checksums matched. [Preflight and build commands](BSS_LIVE_PREFLIGHT.md) · [Broker-free recovery results](BROKER_SESSION_RECOVERY.md)

## Acceptance matrix

| Check | Disposition | Observed result |
| --- | --- | --- |
| HTTPS, startup and session ownership | **PASS** | The registered loopback callback completed with browser certificate validation. S1 used its own scoped TLS truststore. One committed BSS login intent produced generation 1, stored as an encrypted AES-GCM envelope in PostgreSQL. S1 moved from `WAITING_FOR_AUTH` to the same usable generation via BSS. |
| Actual restricted subscriptions | **PASS** | All 32 exact manifest entries were dispatched in FULL mode and each produced accepted observations. Coverage was NIFTY 50 spot, India VIX, two NIFTY futures and 28 NIFTY options split evenly across the 22 and 29 December expiries. Each expiry had seven calls and seven puts. No BANKNIFTY or other out-of-manifest instruments were dispatched or observed. |
| Binary decoding, provider fields and ordering | **PASS** | All 19,411 accepted records carried an exchange timestamp decoded from the wire and their expected canonical identity. Both indices delivered index packets. All 30 derivatives showed populated depth and open interest. No per-instrument ingress, Kafka partition or exchange timestamp ordering regression was observed. |
| Received, rejected and duplicate | **PASS** | S1 counted 2,339 WebSocket frames and 20,545 observations. Normalization accepted 19,411 and classified 1,134 as duplicate provider payloads. There were zero other quality rejections and zero corrupt packets or overflow increments. |
| Kafka and TimescaleDB | **PASS** | All 19,411 accepted identities were read from committed Kafka offsets and matched 19,411 unique SQL records. Kafka-only, SQL-only, duplicate stored identities, metadata mismatches and unreconciled identities were all zero. One SQL batch used the durable spool and replay path before the cutoff. |
| Closed candles | **PASS** | All 288 complete one-minute bars and 32 complete five-minute bars matched across Kafka, TimescaleDB and independent tick recomputation for OHLC, volume, open interest and tick count. The window contained no complete 15-minute bucket. |
| Stability and connection budget | **PASS** | All 36 periodic samples, plus opening and closing checks, showed the same connected S1 socket and active session generation. Zero reconnects, unexpected authentication errors or unusable session samples were observed. BSS held one slot against the run's ceiling of one. |
| Throughput and observed processing time | **PASS** | 35.95 accepted observations per second on average, with a peak of 104 in one ingress second. Gateway ingress to S1 event creation was 0.029 ms p50, 0.092 ms p95 and 0.159 ms p99. The p50 and p95 ages of exchange timestamps at ingress were 0.661 s and 1.260 s, using wire timestamps with one-second resolution. |
| Trading operations | **PASS** | Zero trading endpoint calls and zero orders. The only Kite operations for this run were owner-completed session establishment, session validation, instrument reference retrieval and market-data WebSocket operations. |
| Historical retrieval, second live consumer, live fault recovery and full-session qualification | **NOT TESTED** | The applicable broker-free historical, second-consumer and recovery results remain in the retained acceptance. No live fault, rotation, restart or incumbent cutover was exercised. |

## Measurement boundary and operations

The cold canonical sync first enabled the two futures. It later mapped the two indices, which allowed normal S1 reconciliation to admit the pinned options. The observation began after all 32 were receiving data. No manual mapping edit, scope change or reconnect was needed.

PostgreSQL detected one deadlock on the `market_ticks` insert path at 12:09:56 IST. The async writer spooled 34 ticks and S1 successfully replayed the same file about 18 seconds later. An earlier periodic counter check also reported 32 outstanding SQL writes. The final identity comparison closed with zero gaps. Git comparison confirmed that the persistence, replay and reconciliation code and NIFTY-first persistence settings were identical to the pre-extraction baseline. [KI-68](../11-knowledge-base/KNOWN_ISSUES.md#bss-01l-observations)

Membership used S1 ingress timestamps in `[06:33:00, 06:42:00)` UTC. The read-only SQL snapshot was taken at 06:42:40 UTC and the Kafka observer fixed read-committed end offsets at 06:42:44 UTC. The diagnostic observer committed no consumer offsets. The first comparison misread the quality DLQ's unwrapped record format. The corrected comparison reused both saved captures. The separately scraped quality-passed counter delta of 19,400 straddled the window boundary. The ingress-filtered Kafka and DLQ records give the exact disposition counts, and their sum matches the received counter delta. These observations cover the authorized captured feed. Durable Kafka publication latency and downstream latency remain unmeasured. [Kite WebSocket packet formats](https://kite.trade/docs/connect/v3/websocket/)

Temporary trust for the single loopback leaf was removed from the current Windows user's trust store after the window. The same socket remained healthy using the application's scoped truststore. The isolated gateway remained connected after the measurement. The precise instrument roster, raw captured observations and identity-level comparisons remain owner-local. This smoke test leaves the Kafka power-loss durability, quote latency and downstream authority gates open. [Current release boundary](../01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary)
