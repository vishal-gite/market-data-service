# NIFTY F.4 and F.4R Service 1 qualification

**Decision.** MBDC delivered its controlled 32-instrument NIFTY 50 and India VIX cohort and passed the independent closed-window audit. The single-replica Kafka deployment lost independently observed committed records during abrupt power loss, and a separate profile transport error blocked live operator reconnect. Both are recorded release blockers. The owner froze production development. Offline Service 3 research can use entitled, pinned inputs where source evidence survives.

This Service 1 report includes the shared timeline, recovery, performance and full F.4 ledger for reviewer context. The joint report contains the Service 2 quantitative checks and F.4R section-by-section audit.

| Artifact | Tested source revision | Built artifact SHA-256 |
| --- | --- | --- |
| MBDC | 33bbd4493dadce7a086b0ba0f434ddaa2f1fbb2a | 2eeb693bb435a1e81b7da82aba39334bc7ada5fef51bf04a0803638ed2864f29 |
| QFAE | a7da50b966617ca1348260f058b0a0fe3d34793d | b325969bb7ce983a26002ca82129006695ded87583025ebc67af785139a581c6 |
| FLINK | 33bbd4493dadce7a086b0ba0f434ddaa2f1fbb2a | 8eed6d74a0c3a5d5ce89c20279254e53775af5d024c0b341f70c6d0d2d0942f4 |

[Joint independent review](https://github.com/vishal-gite/market-analytics-service/blob/main/docs/11-roadmap/NIFTY_F4_F4R_QUALIFICATION.md) · [Service 1 aggregate evidence](evidence/nifty-f4-f4r-20261216.json) · [Service 3 upstream contracts](https://github.com/vishal-gite/market-analytics-service/blob/main/docs/architecture/SERVICE_3_UPSTREAM_CONTRACTS.md)


## Pre-crash live-market qualification

Run nifty-f4-20261216-01, private epoch live-f4-20261216-01, 16 December 2026. Tested source MBDC 33bbd4493dadce7a086b0ba0f434ddaa2f1fbb2a and QFAE a7da50b966617ca1348260f058b0a0fe3d34793d. Build and artifact SHA-256 records are in build-and-oracle-provenance.json. The fresh labelled project used isolated Kafka, PostgreSQL, Redis, Flink, Garage, RocksDB and spool state. Prior comparison evidence was copied and checksummed. The preceding deployment remained parked and isolated. Fresh reference and expiry inputs were verified. Pre-feed diagnostics emitted from the new epoch were unavailable. No prior test market data influenced this run.

| Boundary | Clock | Evidence |
|---|---|---|
| Manual session persisted | 13:19:43.618899 IST | SQL session status row |
| Provider socket established | 13:19:45.048950 IST | Gateway and socket health |
| First accepted gateway observation | 13:19:47.844235 IST | Retained ingress in SQL |
| First independent observation of a committed Kafka tick | 13:19:48.766805 IST | Local observer |
| First SQL tick commit | 13:19:49.502754 IST | PostgreSQL commit timestamp |
| Manual active session verified | 13:19:51.069386 IST | Independent broker-connectivity check |
| First eligible v2-chain / 2026-12-22T10:00:00Z / True | 13:20:43.869431 IST | Independent Kafka observer |
| First eligible v2-chain / 2026-12-29T10:00:00Z / True | 13:20:44.953156 IST | Independent Kafka observer |
| First eligible v2-realized / FIFTEEN_MINUTE / True | 14:15:03.808658 IST | Independent Kafka observer |
| First eligible v2-realized / FIVE_MINUTE / True | 13:35:02.915488 IST | Independent Kafka observer |
| First eligible v2-realized / ONE_MINUTE / True | 13:22:02.950532 IST | Independent Kafka observer |
| Last completed archive checkpoint 105 | 14:25:23.286150 IST | Flink JobManager and surviving checkpoint metadata |
| Last sealed observer cursor | 14:26:06.157852 IST | Independent observer gzip footer and cursor |
| Last normalized tick read before power loss | 14:26:12.903785 IST | Complete row from the physically interrupted gzip |
| Last independent chain and contract read | 14:26:13.215248 IST | Complete rows from the interrupted gzip |
| Last SQL-backed accepted market observation | 14:26:13.893412 IST | Gateway ingress clock |
| Last retained tick SQL commit | 14:26:13.943209 IST | PostgreSQL commit timestamp |
| Approximate shutdown boundary | 14:26:14.000000 IST | Latest live clocks and Windows Kernel-Power 41 and EventLog 6008 |

The effective live source window was 66.43 minutes. Cash and derivatives close, final drain and full-session qualification were interrupted. The two managed December 22 and 29 scopes shared a controlled NIFTY 50 and India VIX cohort with two futures and 28 options. All 32 requested FULL subscriptions delivered actual market observations. The exact roster, strikes, options classification, selection evidence and first arrivals are retained. No live rollover or scope widening was executed.

The recovered Kafka tick population contains 140,306 logical IDs. PostgreSQL retained 140,350. The difference is accounted for separately in the power-loss report. The recovered sample averaged 35.19/s, peaking at 160 observations in one second, 296 in five seconds, and 2367 in one minute. The published evidence includes pooled throughput by instrument category. The instrument-level evidence remains owner-local. The surviving quarantine stream includes 8,772 duplicate-payload violations. The independent wire count, original rejected images and exchange sequence completeness are unavailable. Known provider-unsupported index fields were never treated as economic zero.

Independent reconstruction matched 2,116 closed 1m, 416 5m and 96 15m bars, including exact close, volume, OI, tick counts and bucket boundaries. All 22 observed 1m revisions matched their linked before-image and SQL head. Higher-timeframe corrections were unobserved. The last incomplete minute was not extrapolated. Among surviving outputs both managed quote scopes and all three intraday volatility policies achieved evidence-backed private eligibility. The separate capability reports give numerical coverage.

The user completed manual access once via the official login page and desktop notification. The reviewed harness called only read-only profile or market data session and subscription operations. No order endpoint was invoked. No authentication or broker operation occurred after reboot.

### Retained analytical obligations

Of 136,316 applicable surviving quote-source observations, 136,110 have a corresponding eligible Kafka and SQL analytical obligation closure and 206 have no eligible quote in the observed prefix. Those 206 are explicitly unavailable at this boundary. No result is inferred from a later cut. 24 normalized coordinates lack corresponding retained ingress/router evidence and eight accepted route mappings have incomplete shard-coordinate evidence. These are distinct route dispositions, impacted by the interrupted persisted prefix and incomplete drain. Coordinate-level source and output traces remain local.

### Deduplication and moving ATM

A direct accepted-prefix check found 597 adjacent field-distinct pairs with the same prior dedup signature. The changed-field counts overlap: 334 last-traded quantity, 249 total buy quantity, 251 total sell quantity and 263 depth. This independently reproduces the former would-be signature collision and confirms preservation of those actual variants. Full pre-dedup completeness is still unavailable. Later market data contained 284 nearest-strike movements across the two scope comparisons; the pinned 32 remained fixed. No dynamic subscription or expiry transition was exercised.

### Last retained gateway telemetry

The 14:26:10.003 IST scrape recorded 148,974 successfully decoded quote packets, zero corrupt packets and zero queue overflow on the exposed counters. The application reported no active reconnect session while the already-open socket continued producing data. The meter snapshot precedes the power loss and the final committed SQL tick. It cannot supply exact closing packet or rejection counts and must not be subtracted directly from later Kafka or SQL population counts.

## Service 1 capability inventory

| Capability | Status | Evidence |
|---|---|---|
| Exact FULL cohort | PASS | One NIFTY spot, VIX, two futures and 28 options across both validated expiries. Private roster and actual observed first arrival retained. |
| Decoder and normalization | PARTIAL | Exact canonical identity, prices, depth, quantities, volume, OI and time clocks of accepted data. Indices legitimately lack several traded-instrument fields. Actual packet-level wire disposition and day OHLC output unsupported in normalized contract. |
| Field-distinct deduplication | PARTIAL | 8,772 surviving duplicate-payload quarantine records, zero duplicate committed tick IDs and exact closed bars. 597 adjacent accepted pairs would have shared the former dedup signature despite differing on economically meaningful fields. These pairs directly confirm that the earlier reproduced collapse did not occur for those accepted variants. Complete unnormalized input and historically rejected field-distinct variants cannot be independently tested from these records. |
| Kafka and committed SQL | FAIL after power cut | 140,306 surviving Kafka, 140,350 SQL and zero Kafka-only. 16 lost tick IDs independently read before the cut; 28 further SQL-only IDs. |
| Candle reconstruction | PASS | 2,116 one-minute, 416 five-minute and 96 fifteen-minute closed candles. Exact OHLC, volume, counts and nullable OI. |
| Durable corrections | PASS for observed 1m | 22 linked heads. Higher-timeframe late revisions not exercised live. |
| Outbox, Flink and Iceberg | PARTIAL | The initial metadata audit used the wrong S3 region. Both signed reads succeeded with the actual region, and the completed Iceberg row scan verified 2,106 exact rows and 32 committed tail obligations. |
| Live reconnect | FAIL | Session invalidated by transient profile I/O. Operator acknowledgement did not establish a replacement socket. |

## Unexpected power shutdown

Windows Kernel-Power and the final live record clocks establish an unclean shutdown near 14:26:14 IST. The Docker finish times were recorded later by the restarting engine. No project application or Flink job restarted automatically. Only the existing Kafka, PostgreSQL, Redis and Garage containers were started for read-only audit. The forensic consumer used manual assignment, pinned broker identity, read-committed isolation and no offset commits. SQL queries used read-only sessions.

**Kafka durability FAIL.** The pinned cluster and all 25 topic IDs survived across 77 audited partitions. Mounted Kafka partition logs and KRaft metadata remain under /var/lib/kafka/data. The audit recovered 1,105,290 independently verified committed coordinates. It found 0 mismatches against fully sealed observer segments. The interrupted gzip was separate. Its 1,925 parseable pre-crash rows prove 16 committed normalized records, three chain outputs and 42 contract outputs disappeared from the recovered Kafka view. All still exist in SQL. Total SQL-only discrepancies are 44 normalized, three chains and 50 contracts. The remaining 28 tick and eight contract IDs lack an independent pre-crash observer read and remain SQL-backed. No surviving Kafka logical tick lacked an SQL row. There were no duplicate SQL logical identities. Kafka reported corruption and truncating unflushed segments across source, analytical and internal logs. Broker storage was single-replica. The precise host-to-storage failure point is uninstrumented. The chain JDBC offset 4326 exceeds recovered end 4322. The retained contract SQL projection watermark 40388 exceeds its recovered topic end 40336. Offset distances include control positions and cannot be treated as record counts. Do not reuse or auto-reset this epoch.

**PostgreSQL and runtime state PARTIAL.** PostgreSQL replayed WAL and recovered exact committed SQL identities. Redis restored an RDB with 65 keys, 64 with expiry at the captured sampling time. Exact historical key survival and TTLs do not follow from that count. Mounted Streams state holds 38 RocksDB CURRENT files and eight SST files. No files occupied the normal, emergency and broker spools in the read-only inventory. The PostgreSQL volatility continuation checkpoint remains generation 65 with a 32-byte authenticator. Exact post-crash processing, authenticated replay across the damaged source or manual rebootstrap were not exercised. Both live applications remain stopped. No observation during the blackout was classified as internal loss.

**Archive PARTIAL.** The checksummed Flink checkpoint 105 and the earlier savepoint survived. Pre-crash checkpoint 65 reconciled 826 exact archive records with all eight assigned partitions. The initial metadata audit used the wrong S3 region. Both signed reads succeeded with the actual region, and the completed Iceberg row scan verified 2,106 exact rows and 32 committed tail obligations. Reopening the archive writer or changing the catalog could alter original evidence, so the audit preserved it.

**Operator reconnect FAIL.** The session contract expiration was 06:00 IST the next day. At 14:04:22 IST a read-only Kite profile probe hit a java.net.SocketException. The profile adapter wrapped it as AuthException. The session service marked the row INVALID on any exception and cleared its cache. At 14:19:57 the operator reconnect endpoint returned ACCEPTED, but the manager's failed future never disconnected because no active token was available. The original connection continued producing ticks until power loss. The two later application restart drills were not executed. The original code and local draft were preserved.

### Exact archive tail reconciliation

Signed read-only Garage requests returned the current and preceding Iceberg metadata objects. The current Iceberg snapshot records maximum committed Flink checkpoint 105. Exactly 2,106 archive rows match every compared payload identity, source and revision field across Kafka, SQL and Iceberg. All 32 remaining committed SQL/Kafka identities occur at or beyond checkpoint 105's source positions. They are intact in Kafka and the outbox but were unarchived at the power boundary. Kafka and Iceberg have zero logical archive duplicates and the archive DLQ is empty. No writer resumed to drain the tail. A first Java scan timed out under a mismatched audit-client S3 region and passed when configured with the actual Garage region. No catalog or store repair was necessary.

## Comparison and performance

| Area | Earlier verified scope | Current observed scope |
|---|---|---|
| Cohort and live demand | 15 Dec 32 instruments, 300,628 accepted, ~42.03/s, 242/s peak | 16 Dec 32 instruments, 140,350 retained SQL, 140,306 surviving Kafka, 35.19/s and 160/s peak |
| Candle accuracy | F.1 independent accepted capture 4,800 candles, 436 corrections, 32 recovered closes and 151 duplicate redeliveries | 2,628 actual completed heads match, 22 linked 1m; no comprehensive original pre-dedup wire inventory |
| Volatility | F.2 441 retained topology records, 432 complete; independent envelope replay 443/434. Zero eligible in those prior unproven populations. | Actual prospective private eligibility, 66 one-minute, 11 five-minute and one fifteen-minute |
| Capacity and recovery | F.3 through F.3A.1 isolated archive recovery and matched 160/s plus 242/s burst. Enabled SQL p99 4.118 s against 4.101 s disabled. Earlier 23.24 s amid a source deficit. | Live offered load lower and boundaries different; 42/s, 160/s, 242/s synthetic cases not repeated under F.4R |
| Kafka durability | F.3B valid persistent-volume and controlled container recreation evidence | Actual single-host power loss showed Kafka tail truncation with surviving SQL copies |
| Financial verification | Three prior independent Decimal oracles and selected earlier live comparison | Three same oracles reproduced and independent sampled actual inputs compared; evidence given separately |
| Quote p99 | 15 Dec reported about 2.99 s using older eligible SQL measure and population | Both paired selected-input and full-obligation measurements below; no raw comparison of unlike origins |
| Resources and archive | Prior tested controlled recovery, fixed workload, and preserved baseline snapshots | Active resource series and deployed Flink checkpoint survive. Power-loss archive serving and tail accounted separately. |

| Paired latency seconds | p50 | p95 | p99 | Maximum | Samples |
|---|---|---|---|---|---|
| receiptToIndependentReadCommittedKafka | 0.007819 | 0.034237 | 0.173603 | 6.843045 | 132571 |
| exchangeWireTimestampToReceipt | 0.716875 | 1.198829 | 1.563418 | 4.950073 | 140306 |
| envelopePublicationClockToObservedKafka | 0.007754 | 0.033844 | 0.172235 | 6.842981 | 132571 |
| independentKafkaObservationToSqlTickCommitSigned | 0.005177 | 0.038494 | 0.241928 | 5.01646 | 132571 |
| marketReceiptToSqlTickCommit | 0.01356 | 0.084147 | 0.589187 | 5.302835 | 140306 |
| mbdcReceiptToQfaeReceipt | 0.008482 | 0.19299 | 1.72865 | 8.878253 | 140282 |
| qfaeDecodeAndCanonicalization | 0.0 | 0.0 | 0.0 | 0.0 | 140282 |
| calculationStartToReadCommittedv2-chain | 0.087095 | 0.301058 | 0.68939 | 6.866095 | 2343 |
| independentReadCommittedToSqlCommitSignedv2-chain | 0.006013 | 0.023406 | 0.053172 | 2.107696 | 2343 |
| eligibleQuoteMarketCutAgeAtKafkaRead | 1.121185 | 1.963181 | 4.400952 | 9.156491 | 2343 |
| eligibleQuoteMarketCutAgeAtSqlCommit | 1.144874 | 2.107855 | 4.822475 | 9.163925 | 2452 |
| selectedQuoteSourceReceiptToEligibleKafkaChain | 1.574792 | 2.856766 | 5.960317 | 10.632394 | 35799 |
| selectedQuoteSourceReceiptToEligibleSqlChain | 1.59622 | 2.988797 | 6.098952 | 10.639828 | 37465 |
| calculationStartToReadCommittedv2-contract | 0.087113 | 0.301058 | 0.789596 | 11.31408 | 32802 |
| independentReadCommittedToSqlCommitSignedv2-contract | 0.052473 | 0.180525 | 0.358327 | 2.277215 | 32802 |
| sourceReceiptToEligibleKafkaQuote:healthy | 2.784802 | 8.834194 | 48.780407 | 315.04254 | 128389 |
| sourceReceiptToEligibleSqlQuote:healthy | 2.869075 | 8.970431 | 48.788794 | 315.122096 | 128598 |
| sourceReceiptToEligibleKafkaQuote:faultWindow | 116.414074 | 208.979441 | 243.571322 | 348.839874 | 7512 |
| sourceReceiptToEligibleSqlQuote:faultWindow | 4.051548 | 19.914237 | 40.666386 | 157.469681 | 7512 |
| ONE_MINUTE / certifiedToKafkaObserverSeconds | 0.111941 | 0.41931 | 1.678989 | 1.678989 | 63 |
| FIVE_MINUTE / certifiedToKafkaObserverSeconds | 0.10063 | 0.168354 | 0.168354 | 0.168354 | 10 |
| FIFTEEN_MINUTE / certifiedToKafkaObserverSeconds | 0.104778 | 0.104778 | 0.104778 | 0.104778 | 1 |

| Pilot | Limit seconds | Disposition | p99 seconds |
|---|---|---|---|
| receiptToIndependentReadCommittedKafka | 1.0 | PASS | 0.173603 |
| actualAdmittedCalculation | 0.25 | BLOCKED | See per-frame proof or unavailable clock |
| resultReadyToEligibleKafka | 1.0 | BLOCKED | See per-frame proof or unavailable clock |
| sourceReceiptToEligibleKafkaQuote:healthy | 7.0 | FAIL | 48.780407 |
| independentReadCommittedToSqlCommitSignedv2-chain | 1.0 | PASS | 0.053172 |
| closedBarCertificateToKafkaRead | 3 | PASS | See per-frame proof or unavailable clock |

The source-to-eligible obligation path includes waiting for a cut with the current configured source eligibility. Selected-source quote measurement characterizes only records that contributed directly. Negative observer-to-SQL observations mean the SQL row was committed before the independent polling observer saw its Kafka source. Calculation-start to Kafka observation conservatively bounds result-ready latency. Exact mathematical calculation p99, exact Kafka stable commit to SQL clock, wire decoder queue and archive per-row visibility remained unmeasured. MBDC histogram bounds and independent quote/certification stage clocks are in the evidence. No stage percentiles are subtracted. Current cutoff age is evaluated against min(10 s, H/4) for reported configurable horizons. The 20 ms computation objective remains distinct from those clauses. Peak active consumer lag, process CPU/RSS/JVM and GC, network, disk, connection pools and RocksDB resource summaries are preserved. The planned closing samples were interrupted.

### Sampled resource reference

In 67 container scrapes, Docker CPU peaks were 190.40% MBDC, 156.69% QFAE, 518.77% Kafka and 129.27% PostgreSQL, expressed as multi-core Docker percentages. In 62 process samples, used heap peaked at 586,696,032 bytes MBDC and 121,377,880 bytes QFAE, with RSS peaks of 1,013,812 and 715,760 KiB. The QFAE garbage-collection timer reached a cumulative 3,051 pauses and 26.593 seconds by the retained sample. These are sampled counters and rolling maxima, with network/disk counters retained separately. The active aggregate lag peaked at 191 tick-persistence, 485 main QFAE Streams, 4 chain projector, 30 contract projector, 5 proof worker and 32 archive positions. These positions can include Kafka control offsets.

### Observer-gap sensitivity

The full-obligation measurement restricted to receipt and eligible Kafka reads before the Windows observer interruption gave p99 49.047 s across 121,559 successful timing pairs against 7 s (FAIL). This checks that recovery and replay clocks are not required to explain the long tail.

## Independent verification and reproduction

The observations were obtained on the tested application commits shown above. Use the published exact source and the corresponding configuration, APIs and schema definitions to reproduce the methods on an entitled, disposable fixture. The historical market sample, exact rejected-observation evidence and pricing inputs, provider IDs and raw event coordinates remain owner-local. Public artifacts support inspection of actual counts, tolerances, invariants and decisions. A repeat on synthetic inputs supports reproducibility of the method and is a separate acceptance population.

### Input controls and timeline

- A new isolated deployment reserved Kafka metadata/logs and topics, PostgreSQL and TimescaleDB, Redis, application/Kafka Streams state and spools, Flink checkpoint storage and Garage/Iceberg. The prior project was parked with retained evidence. No prior runtime data was used. No shared cleanup or broker recreation was performed after the crash.
- Independently pinned entry revisions were clean and matched GitHub. The run used Java 21, Kafka 3.9.0, PostgreSQL 16.15, TimescaleDB 2.31.0, Redis 7.4.12, Flink 1.20.5 and Garage 1.0.1. MBDC and QFAE migrations reached V48 and V20. Artifact digests are in the JSON. The archived program had the same MBDC source pin and its own SHA-256.
- Preflight checked zero retained source, ticks, candles and outbox records, no saved broker session, one fenced gateway and two verified managed references. Seven unavailable chains and 98 missing contracts came from the new QFAE epoch's pre-feed diagnostics; none was eligible. A missing explicit Kafka retention cap correctly prevented startup until configured. Project-local mount ownership and a Garage health probe were corrected before authentication. The immutable run preserved the verified binaries.
- The current provider instrument-master timestamp, fresh calendar and contract references, and rate/yield vintages were checked before use. The two option expiries were paired around the prior official spot close using seven strikes per expiry; the 28 options, two selected futures, NIFTY spot and VIX delivered FULL observations. The primary cohort stayed fixed as ATM moved. Derivatives and cash closing behavior was outside the captured interval. [NSE trading-hours clarification](https://nsearchives.nseindia.com/web/mediaattachment/2026-11/FAQs_for_CM_and_FO_FOR_CAS_2.0_20261109152618.pdf#page=5) · [RBI rate reference](https://www.rbi.org.in/scripts/BS_PressReleaseDisplay.aspx?prid=64155)

### Identity and closure checks

1. Assign Kafka partitions manually. Verify immutable cluster and topic IDs, beginning and stable end positions and read with read_committed and group commits disabled. Record topic, partition, exact offset, record timestamp and independent first observation separately. Polling visibility is observational and can lag the actual broker commit.
2. Recompute the deterministic MBDC persistence identity from the accepted normalized envelope using the published event contract. Independently query the immutable SQL rows and run both set differences. For QFAE use immutable v2 chain and contract event IDs, count duplicate logical IDs separately, then reconcile selected-scope routes and full cut obligations. Do not silently drop withheld outputs or incomplete inputs.
3. Reconstruct completed OHLC by market and receipt order with a deterministic tie-breaker, then derive valid session deltas from cumulative traded volume, ending OI and tick counts. Compare each head and every observed linked before and after correction. Leave the interrupted last minute and the unavailable raw sequence outside the complete-bar denominator. Compare adjacent accepted values by canonical instrument and partition with the pre-fix signature (price, total volume, OI, and exchange milliseconds), then count distinct accepted quantity and depth changes.
4. Compare every sealed pre-crash coordinate and Kafka record timestamp with the recovered stable prefix. With the unsealed gzip, inflate only through complete JSON lines and preserve the interrupted tail. Verify absent previously *seen* read-committed records against SQL independently. Compare observed consumer and projection watermarks with the recovered end. Kafka positions are offsets and can include transaction control records.
5. Reconcile published SQL outbox payload recordId with committed Kafka and Iceberg identity, provider, canonical key, bucket, revision and comparable fields. Establish whether missing rows were before or at/after the persisted source positions from the completed checkpoint. A first audit used the wrong S3 region; the correct-region read succeeded and supersedes that attempt. The 32 remaining archive records are accounted for and pending.

### Financial and timing checks

The quote reference uses independent Black–Scholes–Merton option repricing, bracketing and bisection for IV, and analytical first and higher sensitivities under pinned carry, expiry and spot values. Stratify eligible cases across both scopes and require comparable input units and causal timestamps. Publish raw price numerical tolerances in INR per unit and IV error in decimal volatility. Relative error near zero can be ill-conditioned; use the absolute case budget alongside the specified relative term. Reconcile futures basis as futures minus the contemporaneous spot, compare parity from exact put and call source records, and retain the selected scope for PCR. Attribution checks reprice only eligible aligned endpoints. The SQL export comprises eligible chain cuts and exact leg links.

Volatility verification independently computes the close-to-close sample variance of chronological log returns, Parkinson, Garman–Klass and Rogers–Satchell from eligible OHLC, plus unannualized intraday realized variance as the sum of squared close returns. Apply the pinned periods per year only where required. Match requested constituent slots, all known-at clocks, exact revision chain, source topic identity and read-committed fence. The independent result uses numerical comparison with an absolute and relative error budget. Missing or rejected inputs remain unavailable.

The synthetic Decimal oracles can be rerun from a clean checkout of the tested QFAE revision with Python 3. Run the following from the repository root. Their observed digests are included in the JSON.

    python verification/batch2_oracle.py
    python verification/batch3_oracle.py
    python verification/batch4_oracle.py

Use paired clock samples on the exact source/output identities for each latency boundary. A zero resolution difference does not show that the work took zero time. Group lag uses the stable end minus the recorded position with negative values clamped only for dashboard lag. Preserve actual negative position differences for recovery diagnosis. The independent Kafka-to-SQL metric is signed because SQL can commit before the audit poll sees a record. The healthy full-obligation p99 fails even when both ends of the pair precede the Windows observer gap. Recovery, final drain, mathematical-only p99 and exact sink readiness clocks stay separately qualified.

### Recovery and freshness pilot coverage

| Pilot clause | Observed disposition |
| --- | --- |
| Source receipt to independent read-committed Kafka at most 1 s p99 | PASS for the 132,571 measured pairs. |
| Admitted mathematical calculation at most 250 ms p99 and result-ready to Kafka at most 1 s p99 | BLOCKED for the exact standalone clocks. Calculation-start to Kafka is a conservative combined duration. |
| Source to usable quote under the configured three-second policy at most 7 s p99 | FAIL. Full-obligation p99 was 48.780 s, and 49.047 s before the observer gap. |
| Eligible Kafka observer to SQL materialization at most 1 s p99 | Measured signed proxy p99 53.2 ms for chains and 358.3 ms for contract projections. Exact broker-commit to SQL clock was unavailable. |
| Closed-bar certification to read visibility at most 3 s p99 | Measured 1m and 5m populations passed. One 15m observation was below the target and gives limited percentile evidence. |
| Fresh quotes for both scopes within 60 s of dependency restoration | NOT TESTED in a successful live recovery. The original operator reconnect did not restore a new session. |
| Fresh volatility within 30 s of first newly complete window after restoration | NOT TESTED. No fresh post-outage processing or live reauthentication ran. |
| Steady/burst drain and complete market close | F.3A.1 fixture thresholds retain their own evidence. F.4 market close and final drain were INTERRUPTED. |

For the observed eligible quote cut age of 4.401 s p99, the configured age formula passes at one minute and longer sampled horizons and fails at the 10-second example. Scope remains limited to the observed sample. This age metric does not satisfy the full-obligation availability pilot.

## Consolidated F.4/F.4R acceptance

Overall FAIL for authoritative live release. F.4 ran one interrupted partial session. Original phase numbering follows the owner prompt.

| F.4 section and requirement | Status | Evidence and disposition |
|---|---|---|
| 1 Release objective | PARTIAL | Cross-service live paths observed. Full release failed Kafka crash durability and a pilot freshness clause. |
| 2 No trading | PASS | Approved manual broker login, read-only verified operations, no order endpoints. |
| 3 Source baselines | PASS | Published source pins, current baseline revisions, migration and artifact provenance verified. |
| 4 Prior evidence | PASS | Prior reports, tests and sanitized ZIP copied and checksummed outside disposable targets. |
| 5 Fresh runtime | PASS | All fresh project dependencies and state isolated; old runtime could not contribute. |
| 6 Cleanup boundary | PASS | Cleanup and exclusion inventory. No unrelated Docker operation. |
| 7 Fresh-state proof | PASS | Empty source/SQL/cache/archive and a new epoch proved before feed. |
| 8 Preflight safeguards | PASS | Readiness, mounted storage and guards independently verified before feed. Abrupt power loss is a separate failure. |
| 9 Clean deployment | PASS | Clean pinned application builds and approved deployment order. |
| 10 Manual notification and login | PASS | Windows popup, official browser and new user-completed manual authentication. |
| 11 Session and references | PASS | Trading calendar, current master and fresh pricing reference evidence for both scopes. |
| 12 Pinned NIFTY scope | PASS | All 32 controlled FULL instruments delivered. NIFTY 50 and VIX only as underlyings. |
| 13 Instrument delivery evidence | PASS | Complete retained selection and actual first-delivery evidence. |
| 14 Duration | INTERRUPTED | About 66 minutes regular trading. Closing and full trading session unobserved. |
| 15 Service 1 ingestion | PARTIAL | Normalized prices, clocks and derivative fields available. Full wire packet and every inbound disposition unverified. |
| 16 Candle agreement | PASS | Exact 2,628 completed bars and 22 links and 597 retained field-distinct previously colliding pairs. Higher-timeframe correction scenario unobserved. |
| 17 Service 2 coverage | PARTIAL | Applicable contract and chain outputs and volatility verified. Live term structure/regime and some quantitative checks unverified. |
| 18 Independent numerics | PASS | Three independent Decimal oracles plus sampled production-cut verification. Unchecked calculations remain explicit. |
| 19 Volatility proof | PARTIAL | 1m/5m/15m actual eligible prefixes and revisions; live post-fault certification unobserved. |
| 20 Point-in-time suitability | PARTIAL | Causal historical evidence and private research suitability. Cross-store continuity and external eligibility authority blocked. |
| 21 Per-hop instrumentation | PARTIAL | Paired clocks, histogram and lag evidence. Exact mathematical p99 and several per-hop clocks not independently available. |
| 22 Pilot latency | FAIL | Full quote obligation p99 exceeds 7 s. Per-stage passes and unavailable budgets recorded separately. |
| 23 Throughput | PASS | Retained rate, peak and cohort counts. No extrapolation to capacity. |
| 24 Resource samples | PARTIAL | Time series and active resource measures recovered. Closing and longer trend interrupted. |
| 25 Recovery | FAIL | Operator reconnect rejected internally, committed Kafka loss after real power outage. Other intended controlled live faults not exercised. |
| 26 Selection and rollover | PARTIAL | Pinned selection and observed ATM evidence. Live add/remove and expiry rollover not executed. |
| 27 Identity reconciliation | FAIL | 44 SQL-only ticks, 3 chains and 50 contracts. No Kafka-only persisted tick and no logical duplicates. |
| 28 Archive | PARTIAL | Checkpoint 105 survived. The initial metadata audit used the wrong S3 region. Both signed reads succeeded with the actual region, and the completed Iceberg row scan verified 2,106 exact rows and 32 committed tail obligations. |
| 29 Evidence retention | PASS | Original evidence and data preserved. Separate sanitized bundle and inventory. |
| 30 Previous comparison | PASS | Comparison distinguishes separate populations, boundaries and historical fixtures. |
| 31 Defect handling | PASS | Preserved defect evidence. No production code changed during F.4R. |
| 32 End-of-session finalization | INTERRUPTED | Graceful end-of-session stop, finalization and drain did not run. |
| 33 Interruption safety | PARTIAL | Durable original checkpoints and evidence recovered. Supervised process ended with the laptop. |
| 34 Acceptance ledger | PASS | All F.4 requirements and component statuses classified individually. |
| 35 Final deliverables | PARTIAL | Reports, evidence and contracts delivered. Missing live/authority outcomes explicitly recorded. |
| 36 Scope boundaries | PASS | Read-only audit, no phase progression or scope expansion. |

| Cross-cutting gate | Status |
|---|---|
| Frozen code and closed-window numerical correctness | PASS for tested populations |
| Retained and power-loss durability | FAIL |
| Live post-crash application replay | NOT TESTED |
| Complete provider-side sequencing | NOT TESTED |
| Higher-timeframe correction and dynamic rollover in this session | NOT TESTED |
| Authoritative Service 3 consumption of private outputs | BLOCKED |
| Daily certification within this intraday execution | N/A |
| Offline Service 3 feature development against retained or synthetic fixtures | PASS, handover only |

## Limitations and approved deferrals

Opening, close, expiry rollover, end-of-session finalization, complete provider sequence visibility, exhaustive wire rejection evidence, higher-timeframe late correction, fresh post-power proof and active post-crash dependency recovery were unobserved. Activity while the host was off is not internal loss. Historical SQL and recovered Kafka disagree only where identified by exact reconciliation, and discrepancy artifacts remain local.

The observer's Windows file-sharing interruption and physical crash create separate clocks and coverage. Records read after a gap do not establish first contemporary Kafka visibility. Individual computation p99 and selected readiness, decoder and archive per-row clocks remain absent. Existing resource samples, finite in duration, cannot establish a general capacity or supported maximum.

Daily certification, historical bulk archive, production promotion of private outputs, Service 3 implementation and any downstream production deployment are outside this frozen F.4R scope. A selected-cohort PCR has no full-market authority. Research may use private fixtures with original market/knowledge cuts and explicit missingness. No licensed raw capture leaves the local evidence store.

## Critical blockers and development freeze

Keep Service 1 and Service 2 development frozen for ordinary feature work. Offline Service 3 development can use the frozen wire shapes and controlled fixtures. Actual authoritative live or historical feature publication needs the following owner decisions. No implementation occurred during F.4R.

1. **Critical, Kafka sudden power-loss durability.** Review the required recovery point for acknowledged data. A zero-loss policy requires a fault-independent durable acknowledgment or replication and storage policy and an isolated real power-loss drill. Reconcile broker tail, SQL, offsets and changelogs before reusing any affected epoch. Do not infer a corrected prefix from PostgreSQL alone.
2. **High, live WebSocket restoration.** If supported live recovery is required, authorize a scoped distinction between definitive credentials rejection and transient profile transport failure and report failed reconnect outcomes. Preserve ordinary manual authentication and gateway fencing. The current deployment's accepted reconnect request did not cause a disconnect or replacement.
3. **Archive authority.** The source job initially attached to one of eight partitions, owing to partition discovery being disabled by the packaged builder default. The same-build savepoint restore attached all eight. Explicit pre-creation and assigned partition verification are the operational prerequisite. The initial metadata audit used the wrong S3 region. Both signed reads succeeded with the actual region, and the completed Iceberg row scan verified 2,106 exact rows and 32 committed tail obligations. The pre-freeze draft archive code and test were preserved uncommitted. Any implementation or archive repair needs separate approval.
4. **Freshness decision.** Reconcile forecast horizons with healthy full-obligation quote delay and authentic availability clocks. The sampled selected quote source can look faster than the whole obligation population. Freeze performance work until it affects a concrete rate or horizon decision; no optional optimization is a prerequisite to offline Service 3.
