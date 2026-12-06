# S1 Final Architecture — Ground-Truth Status

**Status: this document describes the implementation that exists in this repository
today, plus the explicitly-planned target state. Every claim below is tagged
IMPLEMENTED, PARTIALLY IMPLEMENTED, or NOT IMPLEMENTED. Do not treat any "NOT
IMPLEMENTED" section as describing working software.**

This document responds to the "Final Engineering Mandate" for a broker-independent,
institutional-grade Indian market data platform. It intentionally does not claim
completion of items that are not in the codebase. See `S1_FINAL_ACCEPTANCE_REPORT.md`
for the authoritative per-requirement classification.

## 1. Business objective

Provide accurate, normalized, traceable, low-latency Indian exchange market data (NSE,
BSE — equity, index, futures, options) to downstream services (S2 analytics, S3 feature
engineering, and future forecasting/risk/strategy services), without those services
depending on broker-specific identifiers or packet formats.

## 2. Current system architecture (IMPLEMENTED)

```
Kite WebSocket (binary ticks)
  -> JavaNetKiteWebSocketClient (connectivity.websocket)
  -> WebSocketFrameListener
  -> Kite binary decoder (normalization)
  -> Canonical tick model
  -> Instrument resolution (instrument.resolver, backed by Kite instrument master)
  -> Quality validation (quality.validator) incl. per-instrument striped locks,
     Kafka DLQ quarantine (published outside the lock — see G10 fix)
  -> Deduplication / sequencing
  -> Candle aggregation (candle) — 1m/5m/15m, with corrections
  -> Kafka publication (publishing) — idempotent, acks=all for tick producer (G8 fix)
  -> TimescaleDB persistence (persistence)
  -> Checkpointing (recovery) — durability-gated advancement (G3 fix)

Dhan REST (historical only)
  -> DhanHistoricalClient / DhanHistoricalHttpTransport
  -> DhanInstrumentMappingResolver (maps Kite-identity instruments to Dhan security IDs)
  -> historical candle ingestion, rate-limited (DhanRequestRateLimiter)
```

Control plane: Java 21 / Spring Boot — REST APIs, auth orchestration, instrument master,
subscription planning (LEGACY/SHADOW/ADAPTIVE modes — IMPLEMENTED, see
`subscription` package), market calendar, configuration, recovery, observability.

## 3. Broker adapter status (IMPLEMENTED / NOT IMPLEMENTED)

| Broker | Live WebSocket | Historical REST | Instrument master | Status |
|---|---|---|---|---|
| Kite Connect | **IMPLEMENTED** | **IMPLEMENTED** | **IMPLEMENTED** | Production path |
| DhanHQ v2 | **NOT IMPLEMENTED** | **IMPLEMENTED** (deactivated by operator policy) | **NOT IMPLEMENTED** (uses Kite-sourced mapping table) | Historical-only |
| Angel One SmartAPI | **NOT IMPLEMENTED** | **NOT IMPLEMENTED** | **NOT IMPLEMENTED** | No code exists |

There is **no runtime broker-switching capability today**. Live market data is hardcoded
to Kite. Switching the live provider currently requires writing a new adapter, not just
supplying credentials — the "configuration-only switch" requirement in Part 1 of the
mandate is **NOT IMPLEMENTED**.

### What was added this session (real, tested, additive code)

A broker-agnostic foundation layer, `com.marketdata.connectivity.provider`:

- `MarketDataBroker` — canonical broker identity enum (KITE, DHAN, ANGEL_ONE).
- `ProviderCapabilities` / `ProviderCapabilityRegistry` — ground-truth capability
  declarations per broker (see `S1_PROVIDER_CAPABILITY_MATRIX.md`), unit-tested
  (`ProviderCapabilityRegistryTest`, 6/6 passing). This lets any future caller ask
  "can broker X do Y?" against a single source of truth instead of assuming parity.
- `ProviderHealthProvider`, `ProviderRateLimitPolicy` — target interface contracts for
  future broker-agnostic health/rate-limit supervision. **Not yet wired** to the existing
  Kite health/heartbeat or rate-limiter code — retrofitting the live, tested,
  performance-sensitive Kite hot path into new interfaces without a second real
  implementation to validate the abstraction against would risk destabilizing working
  production code for no verifiable benefit (per Part 12 rule 1: preserve existing
  working code; per Part 10: no optimization/refactor without measured justification).

This is deliberately the extent of this session's broker-adapter work. Implementing a
real Dhan live WebSocket decoder or an Angel One SmartAPI 2.0 client requires:
provider sandbox/API access, captured real packet fixtures, and multi-day protocol
verification against official docs — none of which can be fabricated safely in this
session (Part 12 rule 14: "do not invent provider capabilities").

## 4. Canonical instrument identity (PARTIALLY IMPLEMENTED)

**IMPLEMENTED:** `instrument` package has a canonical instrument model, resolver,
mapper, and versioned master refresh backed by the Kite instrument master
(`KiteInstrumentProvider`). Dhan security IDs are mapped to this canonical identity via
`DhanInstrumentMappingRepository`/`JdbcDhanInstrumentMappingRepository`.

**NOT IMPLEMENTED:** there is no Angel One token mapping (no Angel adapter exists to
need one). The full field set mandated in Part 3-C (ISIN, settlement type, currency,
contract multiplier, price scale as distinct fields, ...) has not been audited
field-by-field against the current canonical model in this session — this requires a
dedicated schema review and is **not verified complete or incomplete** here; flagged as
an open item.

## 5. Indian trading calendar (IMPLEMENTED, scope not re-verified this session)

`calendar` package implements exchange-aware market sessions and holiday handling
(pre-existing). This session did not re-verify holiday data against current official
NSE/BSE circulars — see Part 2's instruction to independently verify time-sensitive
rules. **Flagged as requiring a dedicated calendar-data audit**, not performed here.

## 6. Kafka topology (PARTIALLY IMPLEMENTED)

**IMPLEMENTED:** topic separation for ticks, candles (1m/5m/15m, with explicit
`@NewTopic` beans — G19 fix), candle corrections (G2/X2), quality/DLQ events (G10,
X4 in S3). Idempotent, `acks=all` tick producer (G8 fix). Canonical-instrument-keyed
partitioning for ticks.

**NOT IMPLEMENTED:** the full topic list in Part 5 (raw provider events, quote
snapshots, depth snapshots as separate topics, subscription control/status topics) —
only a subset exists. No formal load-test suite exercising 100K–2M events/sec synthetic
targets exists in this repository; no such benchmark was run this session (would
require a provisioned multi-broker Kafka cluster, which is out of scope for a local
development environment without approval for new infrastructure spend/configuration).

## 7. Flink / Iceberg (NOT IMPLEMENTED)

No Flink job, no Iceberg table, no object-storage integration exists anywhere in this
repository or its Docker Compose configuration. This is a substantial, multi-week
build-out (stream processing job, checkpointing, a catalog service, object storage
provisioning) that was not attempted this session. See
`S1_FINAL_ACCEPTANCE_REPORT.md` for explicit BLOCKED/NOT IMPLEMENTED classification.

## 8. Rust data plane (NOT IMPLEMENTED)

No Rust code exists in this repository. The hot path (decode → normalize → validate →
publish) remains pure Java. Per Part 7's own instruction — "if benchmarking demonstrates
no material benefit, document the evidence and retain the simpler implementation" — no
benchmarking has been performed to justify a Rust rewrite, and none was performed this
session (would require JMH/async-profiler baselines against production-representative
load, which this environment cannot safely generate against live broker infrastructure).
This remains an open, unstarted investigation, not a completed one.

## 9. Database ownership (IMPLEMENTED, matches mandate's Part 6 boundaries)

- PostgreSQL: instrument metadata, Dhan mapping table, subscription state, checkpoints,
  recovery/gap records (`persistence`, `recovery`, `instrument` packages).
- TimescaleDB: tick/candle time-series persistence (`persistence`).
- Redis: not currently used by S1 for live quote state (not verified present in this
  session — see Docker Compose; flagged as an open item, not confirmed either way).
- Kafka: real-time distribution, short/medium retention.
- Iceberg + object storage: **NOT IMPLEMENTED** — no long-term analytical tier exists.

## 10. Downstream contracts (IMPLEMENTED, unchanged)

Existing Kafka topics, JSON event schemas, and persistence contracts for S2/S3 were
**not renamed or broken** this session. All Priority 1–7 fixes from the prior execution
phase preserved backward compatibility (verified via existing S1/S2/S3 test suites).

## 11. Security

Credentials remain sourced from environment variables / Spring configuration
(`ApplicationProperties.Kite`, `.Dhan`) — never hardcoded, never logged. No change made
this session.

## 12. Performance targets

No new latency/throughput benchmarking was performed this session beyond the targeted
and full regression test suites already reported in prior checkpoints (Priority 1–7).
Sub-millisecond p99 hot-path and Kafka-visibility targets from Part 10 remain
**unverified** — stated as provisional engineering targets, not measured results.

## 13. Failure scenarios

Covered by existing tests: checkpoint/crash recovery (G3), DLQ quarantine (X4, G10),
candle correction propagation (G2/X2), duplicate Flyway migration (G1). Scenarios not
covered: Flink restart, Iceberg commit failure (no such components exist), Dhan/Angel
live reconnect (no such adapters exist).
