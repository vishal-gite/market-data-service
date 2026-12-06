# ADR-001: Single-Live-Broker Abstraction with Multi-Provider Decoding

## Context
The platform must ingest live ticks from one or more Indian broker APIs
(Kite Connect, DhanHQ, Angel One), each with distinct WebSocket protocols,
binary tick formats, auth flows, and instrument-master conventions.

## Decision
Implement a shared provider abstraction with per-broker decoders/clients, but
designate a single **active live broker** at any time (`LiveMarketDataProvider`)
rather than a runtime-switchable multi-broker live pool. DhanHQ and Angel One
integrations are implemented and tested but not the default active source.

## Rationale
- Avoids duplicate/conflicting live ticks for the same instrument from
  multiple brokers simultaneously.
- Keeps canonical-identity resolution and downstream correctness guarantees
  simpler (one authoritative live source at a time).
- Still allows provider-aware code paths (persistence, Kafka publication,
  archival) to carry correct provenance regardless of which broker is active.

## Consequences
- Switching the active live broker requires a configuration/code change
  (`LiveMarketDataProvider`), not a runtime toggle.
- Historical ingestion can still pull from any configured provider
  independently of the live broker.

## Status
Accepted, implemented. See [`../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md`](../03-data-providers/PROVIDER_CAPABILITY_MATRIX.md).

## Related
`rem-4.2` (provider-aware identity remediation) removed hardcoded
`ProviderName.KITE` assumptions from shared paths while preserving this
single-active-broker policy.
