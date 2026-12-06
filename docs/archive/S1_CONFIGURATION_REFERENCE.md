# S1 Configuration Reference (ground-truth, `ApplicationProperties`)

Source: `com.marketdata.config.application.ApplicationProperties` (prefix `marketdata`).
This is the authoritative, `@Validated` configuration surface today. It covers a subset
of the 45 parameter categories in the mandate's Part 9 — the rest (Flink parallelism,
Iceberg compaction, object storage location, etc.) are **NOT IMPLEMENTED** because the
underlying components don't exist yet (see `S1_FINAL_ARCHITECTURE.md` §7-8).

| Property | Type | Constraints | Notes |
|---|---|---|---|
| `marketdata.provider.historicalSelection` | String | `^(?i:kite\|dhan)$` | Historical-only selector; **does not** control live broker (always Kite); Angel is not a valid value — enforced by regex, so attempting `angel` fails fast at startup rather than silently no-op-ing |
| `marketdata.provider.kite.apiKey` / `apiSecret` | String | `@NotBlank`, no whitespace/quotes | Secrets — sourced from env/secret manager, never logged (verified: no `log.*` call references these fields) |
| `marketdata.provider.kite.redirectUrl` | String | `@NotBlank` | |
| `marketdata.provider.kite.encryptionKey` | String | `@NotBlank` | |
| `marketdata.provider.kite.sessionValidityBuffer` | Duration | `@NotNull` | |
| `marketdata.provider.kite.maxWebsocketConnections` | int | 1–3 | Matches Kite Connect's documented per-account connection limit |
| `marketdata.provider.kite.maxTokensPerConnection` | int | 100–3000 | Matches Kite Connect's documented per-connection subscription limit |
| `marketdata.provider.kite.historicalApiEnabled` | boolean | | |
| `marketdata.provider.kite.historicalMaxRequestsPerSecond` | int | 1–10 | |
| `marketdata.provider.dhan.enabled` | boolean | Cross-validated (`isDhanHistoricalConfigurationValid`) | Must be `false` unless `historicalSelection=dhan` AND all other Dhan fields are valid — prevents a half-configured Dhan adapter from silently activating |
| `marketdata.provider.dhan.accessToken` | String | Required if enabled, no whitespace | Secret |
| `marketdata.provider.dhan.timestampUnit` | String | `SECOND\|MILLISECOND` | |
| `marketdata.provider.dhan.timestampEpoch` | String | `UNIX_1970\|EPOCH_1980` | Dhan historical API has used a non-Unix epoch in some endpoints historically — this field exists specifically to avoid silently misinterpreting timestamps, matching the mandate's Part 4 instruction |
| `marketdata.provider.dhan.intradayEndBoundary` | String | `INCLUSIVE\|EXCLUSIVE` | |
| `marketdata.provider.dhan.requestTimezone` | String | Must parse as `ZoneId` | |
| `marketdata.provider.dhan.maxRequestsPerSecond` | int | 0–5 | |
| `marketdata.ingestion.workerThreads` | int | ≥1 | |
| `marketdata.ingestion.ringBufferSize` | int | ≥1024 | Bounded — satisfies "no unbounded queue" requirement |
| `marketdata.ingestion.idleTimeout` / `heartbeatInterval` | Duration | `@NotNull` | |
| `marketdata.buffer.batchFlushSize` | int | ≥500 | |
| `marketdata.buffer.flushInterval` | Duration | `@NotNull` | |
| `marketdata.health.staleTickThreshold` | Duration | `@NotNull` | |
| `marketdata.health.reconnectBackoffMin` / `reconnectBackoffMax` | Duration | `@NotNull` | Exponential-backoff bounds |
| `marketdata.historical.*` | various | | Underlying/options/futures/backfill toggles and batch sizing; see record definitions |

## What's missing relative to Part 9 (NOT IMPLEMENTED)

No configuration keys exist yet for: Angel One credentials, provider failover/shadow
mode (beyond the existing subscription LEGACY/SHADOW/ADAPTIVE rollout — which is a
different "shadow" concept, applying to subscription *selection logic*, not broker
*failover*), Kafka topic/partition/retention as app-level config (these are currently
set directly in `KafkaTopicConfig`/`KafkaProducerConfig` Java code, not externalized
properties), TimescaleDB retention/compression policy, Redis TTLs, Flink parallelism/
checkpoint intervals, Iceberg target file size/compaction policy, object storage
location, or data archival policy. Each of these requires the underlying component to
exist first (see `S1_FINAL_ARCHITECTURE.md`).

## Validation behavior (verified)

`isDhanHistoricalConfigurationValid()` is an `@AssertTrue` cross-field validator —
confirmed by reading `ApplicationProperties.java` directly; Spring's
`@ConfigurationProperties` + `@Validated` combination rejects the application context
at startup if this returns `false`, satisfying the mandate's "reject invalid
configurations at startup" requirement for at least the Dhan historical path.
No equivalent cross-field validator exists yet for Kite (e.g. there's nothing
preventing `maxTokensPerConnection` from being set inconsistently with
`maxWebsocketConnections` relative to actual subscribed instrument counts at runtime —
that check happens in the subscription capacity manager, not at config-load time).
