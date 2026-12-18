# MBDC agent onboarding

The current NIFTY boundary lives in the [published F.4/F.4R qualification](../01-overview/NIFTY_F4_F4R_QUALIFICATION.md). Recovering the evidence is read-only and preserves the freeze. Do not reopen the damaged Kafka epoch or resume the operator's market session based on an older active-run checkpoint.

Kite session ownership is in [BSS](https://github.com/vishal-gite/broker-session-service). S1's consumer, socket and historical boundaries are listed in the [extraction inventory](../07-implementation/BROKER_SESSION_EXTRACTION.md).

The verified BSS and S1 extraction scope is frozen for ordinary development. Start a resume or review with the [engineering closure](../08-testing/BSS_RELEASE_CLOSURE.md) and its exact application revisions. Live scope and socket changes require a new owner-authorized task. Use the [existing release gates](../01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary) for production qualification.

MBDC owns generic provider connectivity, instrument identity, data qualification, normalization, distribution and historical data. It does not own analytics or predictions. Start with [AGENTS.md](../../AGENTS.md), [current release status](../01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary), [runtime flows](../02-architecture/KEY_FLOWS.md), and the [configuration reference](../09-operations/CONFIGURATION_REFERENCE.md).

| Change | Start with |
| --- | --- |
| Subscription, ownership or reconnect | `SelectionProperties`, `RestrictedLiveUniverse`, `AdaptiveSubscriptionSelectionEngine`, `SubscriptionServiceImpl`, `WebSocketConnectionManagerImpl` and `LiveGatewayOwnership`. Read the [restricted runbook](../09-operations/RUNBOOKS.md#nifty-first-restricted-gateway). |
| Decoder, quality, storage or events | `IngestionWorker`, `InstrumentPartitionRouter`, `KiteBinaryPacketDecoder`, `MarketDataNormalizationServiceImpl` and the [downstream contract](../06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md). |
| Historical, corrections or schema | [Execution entry points](../07-implementation/EXECUTION_ENTRY_POINTS.md), [invariants](CRITICAL_INVARIANTS.md), [migration history](../05-data-platform/MIGRATION_HISTORY.md) and [change impact guide](CHANGE_IMPACT_GUIDE.md). |

For durability and archive work, start with the [F.3 Kafka runbook evidence](../09-operations/RUNBOOKS.md#kafka-data-directory-verification) and the paired QFAE execution tracker. Keep the incumbent broker attached to its original storage until an authorized maintenance and cutover procedure succeeds.

For gateway hard-stop recovery, distinguish the DB spool failure path from offsets already committed to Kafka before the SQL buffer flushed. Start with [committed tick identity recovery](../09-operations/RUNBOOKS.md#recover-committed-live-tick-identities). Review exact source topic identity, the acceptance marker and both durable positions before approving any replay.

Before editing, verify local and remote revisions, working-tree changes and the authorized phase. The `nifty-first` gateway profile is an opt-in configuration. Keep BANKNIFTY and the historical role available. Use source and YAML defaults before older notes. Keep deployed manifests private and versioned, use additive database migrations and preserve Kafka schema, keys, ownership and correction lineage.

Use Java 21 and run `mvn test` or `mvn verify` from the root. Run `mvn -f flink-datalake/pom.xml test` for the standalone archive module. For live work follow the owner-approved manual authentication checklist. Use disposable infrastructure for broker-free tests. Never place orders, reset shared offsets, delete stores, clear an unfenced gateway claim, or include credentials in evidence. [Testing](../08-testing/TESTING_STRATEGY.md) · [Runbooks](../09-operations/RUNBOOKS.md)

Record the revision, affected behavior, executed checks and outstanding gates in the current status or linked QFAE tracker. On resumption, inspect existing changes, process state and recorded logs and start from the first unverified step. Protect user changes and publish only the authorized scope. [Documentation maintenance](DOCUMENTATION_MAINTENANCE.md)
