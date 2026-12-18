# BSS-01C engineering closure

Broker Session Service (BSS) is the sole Kite session owner. Market Broker Data Cluster (MBDC, Service 1) consumes the authorized session for market data and retains independent instrument selection, sockets, subscriptions, historical requests and gateway fencing. The extraction and recovery scope is frozen for ordinary development. Future changes to that scope require an explicit owner-authorized task. [S1 PR #1](https://github.com/vishal-gite/market-data-service/pull/1) · [Source inventory](../07-implementation/BROKER_SESSION_EXTRACTION.md)

## Verified baselines

| Artifact | Exact application revision |
| --- | --- |
| BSS | `262ff301cb42f79fbd3e12494f56ce6cd3cbd65c` |
| MBDC | `c8bdbbdc230139776f937e9f690af272dd237f43` |

The S1 review compared the extraction against `136c1f8137abed3a53a4a896a983cac57a8e9db9`. The closure changes are documentation. PR #1 is the publication record for the S1 merge revision, while the application commits above pin the exact tested pair. [Live report](BSS_LIVE_VERIFICATION.md) · [Recovery report](BROKER_SESSION_RECOVERY.md) · [BSS baseline record](https://github.com/vishal-gite/broker-session-service/blob/main/README.md#verified-baseline)

## Isolated gateway retirement

On 18 December 2026, the pre-stop audit matched 91,579 committed Kafka identities to TimescaleDB at a bounded ingress cutoff. After SIGTERM, S1 reported a successful SQL writer drain. The final read-committed audit matched all 93,823 committed identities to unique SQL rows, with zero Kafka-only, SQL-only or duplicate identities. These closure counts cover the whole isolated epoch. The nine-minute live smoke retains its original 19,411-record population. The read-only observer committed no offsets.

BSS owner status showed zero held slots after S1 shut down at 12:45:26 IST. The shutdown path releases the exact process claim only after confirming transport closure. BSS generation 1 was still active and usable. The separate S1 SQL gateway claim remains available for the normal fenced replacement procedure. The verification databases, Kafka logs, four named volumes, configuration and evidence were preserved. Zero new login, session revocation, trading endpoint calls or orders occurred during closure. [Gateway retirement procedure](../09-operations/RUNBOOKS.md#retire-an-isolated-kite-gateway)

## Acceptance cross-check

All 15 extraction, 12 recovery and 22 live smoke evidence checksums passed. The table accounts for the original broker-free acceptance requirements. The real broker scope is recorded in the separate [live acceptance matrix](BSS_LIVE_VERIFICATION.md#acceptance-matrix). [BSS verification ledger](https://github.com/vishal-gite/broker-session-service/blob/262ff301cb42f79fbd3e12494f56ce6cd3cbd65c/docs/VERIFICATION.md#acceptance-ledger)

| Criterion | Disposition and evidence |
| --- | --- |
| BSS-01 | **PASS**. One durable exchange and generation with idempotent callback replay. |
| BSS-02 | **PASS**. S1 and a separate Sentinel fixture consumed the same generation on separate mock-broker sockets. |
| BSS-03 | **PASS**. Independent subscriptions, unsubscribe and consumer stop preserved the other consumer and shared session. |
| BSS-04 | **PASS**. BSS and consumer restarts recovered the stored generation. |
| BSS-05 | **PASS**. Startup, missed updates and stale generations reconciled. |
| BSS-06 | **PASS**. Transient provider failures degraded availability. Confirmed rejection and expiry withheld credentials. |
| BSS-07 | **PASS**. Concurrent issuers, ambiguous exchange and persistence failure published no false generation. |
| BSS-08 | **PASS**. Binding mismatches, unauthorized consumers and replay were rejected. |
| BSS-09 | **PASS**. Generation-scoped validation, rotation and revocation protected the latest session. |
| BSS-10 | **PASS**. Outage caching respected validation age, expiry and confirmed invalidation. |
| BSS-11 | **PASS**. Allocation limits, process fencing, late closure and reconnect overlap were exercised. |
| BSS-12 | **PASS**. The historical path used BSS credentials. Existing manifest and gateway checks remained in force. |
| BSS-13 | **PASS**. Binary ingestion produced matching normalized Kafka and SQL records. |
| BSS-14 | **PASS**. Migration and rollback rehearsals fenced the previous issuer before restoring the other. |
| BSS-15 | **PASS**. Static, packaged class and runtime route audits showed S1's BSS client and removal of its Kite issuer, fallback, session store and scheduler. |
| BSS-16 | **PASS**. Privileged routes, no-store handling, redaction, encrypted storage and corrupt-ciphertext rejection were verified. |
| BSS-17 | **PASS**. Reused the verified S1 930 passes and one conditional skip, BSS three passes and Sentinel fixture four passes. The unchanged Flink module retained 102 passes and one conditional skip. |
| BSS-18 | **PASS**. The inventories, deployment and rollback guidance, published source revisions and checksummed evidence were reviewed. |

## Release boundary

The tested release covers Kite session ownership, S1 integration, broker-free recovery and one bounded S1 live smoke on the pinned 32-instrument NIFTY cohort. The second Sentinel consumer was a broker-free fixture. Live historical access, a second live consumer, deliberate live faults and full-session qualification remain outside that evidence. KI-68 records the recovered 34-tick SQL batch deadlock. The existing Kafka power-loss durability, quote latency and downstream authority gates remain open. [Current release status](../01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary) · [KI-68](../11-knowledge-base/KNOWN_ISSUES.md#bss-01l-observations)
