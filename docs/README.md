# MBDC documentation index

The [BSS engineering closure](08-testing/BSS_RELEASE_CLOSURE.md) records the verified application pair, acceptance and isolated-gateway retirement. [Current release status](01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary) tracks the remaining production gates.

| Domain | Authoritative entry points |
| --- | --- |
| Responsibilities and status | [Purpose](01-overview/SERVICE_PURPOSE.md), [requirements](01-overview/FUNCTIONAL_REQUIREMENTS.md), [scope](01-overview/SCOPE_AND_BOUNDARIES.md), [current release boundary](01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary), [F.4/F.4R qualification](01-overview/NIFTY_F4_F4R_QUALIFICATION.md) |
| Implemented live and historical flows | [Architecture and sequence diagrams](02-architecture/KEY_FLOWS.md), [execution paths](07-implementation/EXECUTION_ENTRY_POINTS.md), [source navigation](13-ai-enablement/CODEBASE_NAVIGATION.md) |
| Providers and data quality | [Capability matrix](03-data-providers/PROVIDER_CAPABILITY_MATRIX.md), [Kite session and fields](03-data-providers/KITE_CONNECT_INTEGRATION.md), [BSS extraction](07-implementation/BROKER_SESSION_EXTRACTION.md), [field mapping](03-data-providers/FIELD_MAPPING_REFERENCE.md), [canonical identity](04-data-processing/NORMALIZATION_AND_IDENTITY.md), [quality and dedup](04-data-processing/DATA_QUALITY_AND_DEDUP.md), [candles and corrections](04-data-processing/CORRECTIONS_AND_RECONCILIATION.md) |
| Operational and downstream contracts | [Configuration](09-operations/CONFIGURATION_REFERENCE.md), [runbooks](09-operations/RUNBOOKS.md), [Kafka topics](06-api-contracts/KAFKA_TOPICS_REFERENCE.md), [QFAE integration](06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md), [REST](06-api-contracts/REST_API_REFERENCE.md) |
| Storage and historical | [PostgreSQL](05-data-platform/DATABASE_ARCHITECTURE.md), [migrations](05-data-platform/MIGRATION_HISTORY.md), [Redis](05-data-platform/REDIS_USAGE.md), [Flink archive](02-architecture/flink-iceberg/STREAMING_ARCHIVE_JOB.md), [bounded derivation](02-architecture/flink-iceberg/BOUNDED_DERIVATION_JOB.md) |
| Verification and limitations | [Tests](08-testing/TESTING_STRATEGY.md), [performance evidence](10-performance/PERFORMANCE_CHARACTERISTICS.md), [known issues](11-knowledge-base/KNOWN_ISSUES.md), [limitations](11-knowledge-base/KNOWN_LIMITATIONS.md), [pending work](11-knowledge-base/PENDING_WORK.md) |
| Decisions and history | [ADR index](12-decisions/README.md), [historical archive](archive/README.md), [dated root live report](../SERVICE-1-IMPLEMENTATION-STATUS.md) |
| AI and contribution | [Instructions](../AGENTS.md), [fast onboarding](13-ai-enablement/PROJECT_CONTEXT.md), [change protocol](13-ai-enablement/AI_TASK_PLAYBOOK.md), [documentation maintenance](13-ai-enablement/DOCUMENTATION_MAINTENANCE.md) |

Use active source and configuration for implemented behavior. An isolated fixture verifies its stated path. A previous live report retains its original deployment and date. Neither establishes the current NIFTY scope's sustained or recovery capacity.
