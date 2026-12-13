# Kite Connect (Zerodha) Integration Reference

Status: **Active, fixed live broker** for this service. `LiveMarketDataProvider.current()`
(`../../src/main/java/com/marketdata/instrument/canonical/LiveMarketDataProvider.java`) hardcodes
`ProviderName.KITE` as the single live-broker policy — regardless of which other providers are
enabled, every generic live-path component (publishing, persistence, quarantine, candle
correction) currently attributes live ticks/candles to Kite. Historical ingestion is
provider-selectable independently via `marketdata.provider.historical-selection` (default `kite`).

## 1. Capabilities summary

| Capability | Status | Evidence |
|---|---|---|
| Live WebSocket market data | Supported, active | `KiteLiveMarketDataProvider` reports `liveMarketDataSupported=true` |
| Historical REST data | Supported, active (default historical provider) | `KiteHistoricalClientImpl.java` |
| Instrument master | Supported | `KiteInstrumentProvider`, `KiteInstrumentMappingSyncService` |
| Market depth (5-level) | Supported, live only (full/188-byte packet) | `KiteBinaryPacketDecoder.parseMarketDepth` |
| Open interest (live) | Supported for F&O (full packets) | `KiteBinaryPacketDecoder.parseFullPacket` |
| Open interest (historical) | Supported via `fetchOpenInterest` flag | `KiteHistoricalClientImpl` |
| Multiple simultaneous live sockets | Not exercised in config | `max-websocket-connections: 1` |
| Automatic token refresh | **Not supported** — requires a fresh login (`request_token` flow) each expiry | `AuthSessionScheduler` only *checks* validity, does not refresh |

## 2. Authentication flow

Controller: `KiteAuthController` (`../../src/main/java/com/marketdata/auth/controller/KiteAuthController.java`),
base path `/api/v1/auth/kite`:

| Endpoint | Method | Purpose |
|---|---|---|
| `/login` | GET | Redirects browser to the Kite Connect login URL |
| `/login-url` | GET | Returns the login URL as JSON (`LoginUrlResponse`) without redirecting |
| `/callback` | GET | Accepts Kite's redirect (`request_token`, `status`, `action`), exchanges the token, returns `AuthStatusResponse` |
| `/status` | GET | Reports current session status |
| `/revoke` | POST | Revokes the stored session (204) |

Flow:
1. `KiteConnectAuthProvider` (`../../src/main/java/com/marketdata/auth/provider/KiteConnectAuthProvider.java`)
   wraps the official Kite Connect SDK, constructed with the configured API key.
   `getLoginUrl()` delegates to the SDK's `getLoginURL()` — the service does not hand-build the
   query string.
2. User authenticates on Zerodha's site; Zerodha redirects to the configured `redirect-url` with
   `request_token`/`status`/`action`.
3. `AuthCallbackValidator` (`../../src/main/java/com/marketdata/auth/validator/AuthCallbackValidator.java`)
   rejects a missing/malformed `request_token` or a non-`login` `action`. **No independent
   application-side checksum/signature re-verification was found** beyond this parameter
   validation — the actual `request_token` → `access_token` exchange (which is where Kite's
   SDK performs the SHA-256 checksum handshake internally) happens in
   `KiteConnectAuthProvider.exchangeToken()`, calling the SDK's `generateSession(requestToken,
   apiSecret)`.
4. `KiteAuthServiceImpl` (`../../src/main/java/com/marketdata/auth/service/KiteAuthServiceImpl.java`)
   encrypts the returned access token (and optional public token) via
   `AesTokenEncryptionService` (`../../src/main/java/com/marketdata/auth/service/AesTokenEncryptionService.java`,
   AES with Base64-encoded IV+ciphertext), builds an `AuthSession`
   (`../../src/main/java/com/marketdata/auth/model/AuthSession.java`), and persists it through
   `AccessTokenRepository`/`JdbcAccessTokenRepository`.
5. `KiteSessionAuthenticatedEvent` (`../../src/main/java/com/marketdata/auth/event/KiteSessionAuthenticatedEvent.java`)
   is published on successful authentication so other components (e.g. WebSocket connection
   startup) can react.

**Session validity / refresh:**
- `AuthSession.isExpired(now)` treats a session as expired if past `expiresAt` or not `ACTIVE`.
- `AuthSessionScheduler` (`../../src/main/java/com/marketdata/auth/scheduler/AuthSessionScheduler.java`)
  runs `runPreMarketAuthVerification()` weekdays at 08:30 IST and `runIntradaySessionCheck()` every
  15 minutes from 09:00–15:00 IST, both calling `validateCurrentSession()` (which re-validates the
  decrypted access token against Kite's profile endpoint via `KiteConnectAuthProvider.getProfile()`).
  **These are health checks, not refreshes** — Kite Connect access tokens cannot be silently
  refreshed; expiry requires a new interactive login via `/login`.
- `session-validity-buffer: 30m` (`marketdata.provider.kite.session-validity-buffer`) is declared
  in `ApplicationProperties.Kite`; its exact arithmetic use should be confirmed directly in
  `KiteAuthServiceImpl` before being quoted as a precise cutover rule — treat the 30-minute figure
  as a configured buffer, not a verified formula, beyond what is stated here.

### Configuration properties (`marketdata.provider.kite.*`)

| Property | Env var | Default | Purpose |
|---|---|---|---|
| `api-key` | `KITE_API_KEY` | — (required) | Kite Connect app API key |
| `api-secret` | `KITE_API_SECRET` | — (required) | Kite Connect app API secret |
| `redirect-url` | `KITE_REDIRECT_URL` | — (required) | OAuth redirect/callback URL |
| `encryption-key` | `TOKEN_ENCRYPTION_SECRET` | — (required) | AES key for at-rest token encryption |
| `session-validity-buffer` | — | `30m` | Buffer before expiry treated as "still valid" (see caveat above) |
| `max-websocket-connections` | — | `1` | Max concurrent Kite WS connections (`@Max(3)` in `ApplicationProperties.Kite`) |
| `max-tokens-per-connection` | — | `3000` | Max instruments subscribed per WS connection (`@Max(3000)`) |
| `historical-api-enabled` | — | `true` | Gate for `KiteHistoricalClientImpl.fetchHistoricalData()` |
| `historical-max-requests-per-second` | — | `3` | Historical REST rate limit (`HistoricalRateLimiter`), bounded 1–10 |

## 3. Live WebSocket protocol and binary tick decoding

Client: `JavaNetKiteWebSocketClient` (`../../src/main/java/com/marketdata/connectivity/websocket/JavaNetKiteWebSocketClient.java`),
implementing `KiteWebSocketClient` (`../../src/main/java/com/marketdata/connectivity/websocket/KiteWebSocketClient.java`).
Connects over Java's `HttpClient` WebSocket API using Kite's `binary` subprotocol.

Subscription control messages (JSON text frames):
```
{"a":"subscribe","v":[<instrument_token>, ...]}
{"a":"unsubscribe","v":[<instrument_token>, ...]}
```
`WebSocketFrameListener` (`../../src/main/java/com/marketdata/connectivity/websocket/WebSocketFrameListener.java`)
notes Kite sends **no formal subscribe/unsubscribe acknowledgement**; successful subscription is
inferred only from subsequent tick flow.

### Binary packet decoding — `KiteBinaryPacketDecoder`

`../../src/main/java/com/marketdata/ingestion/parser/KiteBinaryPacketDecoder.java` decodes the raw
binary frame (big-endian). Frame structure: a 2-byte packet count, followed by that many
sub-packets each prefixed with a 2-byte length. Sub-packet type is resolved by **byte length**:

| Length (bytes) | Type | Fields decoded |
|---|---|---|
| 8 | LTP | `instrumentToken`, `lastPrice` only |
| 28 | Index quote | LTP, OHLC (no volume/OI; indices don't trade) |
| 32 | Index quote + exchange timestamp | Same as above + `exchangeTimestamp` |
| 44 | Quote | LTP, last qty, avg price, volume, buy/sell qty, OHLC |
| 184 | Full (no OI tail growth) | Quote fields + OI + OI day high/low + exchange timestamp + 5×5 market depth |
| 188 | Full (4 trailing extension bytes, skipped) | Same as 184-byte full packet |

Full-packet layout (184/188 bytes), per the documented wire layout in the decoder's Javadoc:
bytes 4–43 quote fields, 44–47 last-traded timestamp (epoch seconds), 48–59 OI/OI-high/OI-low,
60–63 exchange timestamp (epoch seconds; falls back to last-traded timestamp if zero), 64–183
market depth (5 bids + 5 asks, 12 bytes each: qty(4) + price-paise(4) + order-count(2) + 2 bytes
padding consumed and discarded). All price fields are integer **paise** (last price, OHLC, depth
prices) and are converted to rupee `BigDecimal` by a downstream normalizer, not the decoder itself.
The decoder deliberately re-tags any full packet carrying OI as `RawTickType.FULL_OI` so downstream
normalization always preserves OI regardless of the original 184/188-byte distinction.

Decoder tests: `../../src/test/java/com/marketdata/ingestion/parser/KiteBinaryPacketDecoderTest.java`.

### Connection limits

`max-websocket-connections: 1` / `max-tokens-per-connection: 3000` are declared/validated in
`ApplicationProperties.Kite` and consumed by `SubscriptionBudgetManager`, which computes the total
subscribable-token budget as `max-tokens-per-connection × max-websocket-connections`. The current
configuration provisions a single connection; nothing in the inspected manager code forces
single-connection behavior structurally, it is simply what's configured today.

### Reconnect / health

Shared (not Kite-specific) infrastructure: `../../src/main/java/com/marketdata/connectivity/reconnect/ReconnectManager.java`
and `ReconnectPolicy.java`, driven by `marketdata.health.reconnect-backoff-min` (`500ms`),
`reconnect-backoff-max` (`10s`), and `reconnect-max-attempts` (`0`, intended as unlimited —
confirm exact semantics in `ReconnectPolicy` before treating as a hard guarantee).
`ConnectionHealthMonitor`/`HeartbeatMonitor` (same `connectivity` package) track staleness via
`marketdata.health.stale-tick-threshold` (`15s`).

## 4. Historical data

Client: `KiteHistoricalClientImpl` (`../../src/main/java/com/marketdata/historical/client/KiteHistoricalClientImpl.java`),
selected when `marketdata.provider.historical-selection=kite` (the default). `fetchHistoricalData()`:
1. Checks `historical-api-enabled`.
2. Acquires a permit from `HistoricalRateLimiter` (reads `historical-max-requests-per-second: 3`).
3. Converts the requested instants to Kite's date format.
4. Delegates to the Kite Connect SDK's `getHistoricalData(from, to, instrumentToken, interval,
   continuous, fetchOpenInterest)` via `DefaultHistoricalApiClientFactory`
   (`../../src/main/java/com/marketdata/historical/client/DefaultHistoricalApiClientFactory.java`).
   Because this call goes through the SDK rather than a literal REST URL in this codebase, the
   underlying Kite REST route is **not independently assertable from this source alone**
   (SDK-internal).
5. Broker/network failures become `HistoricalClientException`; network errors are marked
   retryable.

Date-range chunking is handled by shared infrastructure, not Kite-specific:
`HistoricalDateChunker.partitionIntoChunks()` (`../../src/main/java/com/marketdata/historical/chunk/HistoricalDateChunker.java`)
and `DateWindowValidator.java`, bounded by `marketdata.historical.backfill.max-chunk-days: 60`.
Supported intervals are enumerated by `HistoricalInterval` — treat that enum as the authoritative
list rather than assuming full parity with Kite's documented interval set.

### Known historical limitations (per prior capability-matrix docs, re-verify before relying on)

`../HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md` and `../HISTORICAL_PROVIDER_GAP_AND_ALTERNATIVES.md`
flag these as gaps for Kite historical data — **unverified / inherited from prior documentation**,
not re-confirmed against a live Kite account in this pass:
- Historical option-chain snapshots (multi-strike depth over time) are not available via the
  standard candle API.
- Historical order-book depth is not available (Kite's historical API only returns OHLCV(+OI)
  candles).
- Corporate-action-adjusted historical series and historical lot-size changes are not modeled.

## 5. Instrument master

- `KiteInstrumentProvider` (`../../src/main/java/com/marketdata/instrument/provider/KiteInstrumentProvider.java`)
  is the Kite-specific `InstrumentProvider` implementation feeding the shared instrument-master
  pipeline (`InstrumentMasterServiceImpl`, `StreamingCsvInstrumentParser`, `InstrumentMasterScheduler`).
- `KiteInstrumentMappingSyncService` (`../../src/main/java/com/marketdata/instrument/kite/KiteInstrumentMappingSyncService.java`)
  syncs Kite instruments/derivatives into canonical instrument mappings via
  `CanonicalInstrumentMappingService`, and can record snapshots.
- The exact Kite instrument-dump CSV URL and refresh cadence were not independently confirmed in
  this pass — verify directly in `KiteInstrumentProvider` before stating a specific URL/schedule
  as fact.

## 6. Error handling and retries

| Failure | Representation | Location |
|---|---|---|
| Token exchange failure | `KiteTokenExchangeException` | `../../src/main/java/com/marketdata/auth/controller/exception/KiteTokenExchangeException.java`, handled by `KiteAuthExceptionHandler` |
| Invalid callback checksum/params | `InvalidChecksumException` | `../../src/main/java/com/marketdata/auth/controller/exception/InvalidChecksumException.java` |
| Expired token | `TokenExpiredException` | `../../src/main/java/com/marketdata/auth/controller/exception/TokenExpiredException.java` |
| Historical broker/network error | `HistoricalClientException` | `KiteHistoricalClientImpl` |
| WebSocket reconnect | Shared `ReconnectManager`/`ReconnectPolicy` with configured backoff | — |

`CircuitBreakerException`/`RateLimitExceededException` (`../../src/main/java/com/marketdata/common/exceptions/`)
exist as shared types but were **not confirmed to be Kite-specific call sites** in this pass.

## 7. Relevant tests

- `../../src/test/java/com/marketdata/auth/controller/KiteAuthControllerTest.java`
- `../../src/test/java/com/marketdata/auth/controller/exception/KiteTokenExchangeExceptionTest.java`
- `../../src/test/java/com/marketdata/connectivity/provider/KiteLiveMarketDataProviderTest.java`
- `../../src/test/java/com/marketdata/historical/client/KiteHistoricalClientImplTest.java`
- `../../src/test/java/com/marketdata/ingestion/parser/KiteBinaryPacketDecoderTest.java`
- `../../src/test/java/com/marketdata/instrument/kite/KiteInstrumentMappingSyncServiceTest.java`
- `../../src/test/java/com/marketdata/instrument/kite/KiteInstrumentMappingSyncServiceSnapshotTest.java`
- `../../src/test/java/com/marketdata/historical/chunk/HistoricalDateChunkerTest.java` (shared, not Kite-only)

## 8. Runtime verification status

Per `../service-1-phase5/EXECUTION_TRACKER.md` and `../service-1-phase5/SESSION_EVIDENCE_SUMMARY.md`
(Docker-runtime verification pass):
- The stale pre-session `app` container booted end-to-end against real Postgres/Kafka/Redis,
  successfully hot-reloading 121,085 instruments via the Instrument Resolver — this exercises the
  shared instrument-master pipeline, not Kite-specific live-tick flow.
- `/actuator/health` reported `DOWN` due to **the expected absence of a live Kite session** (no
  credentials configured in that environment) plus an unrelated spool-directory permission issue
  — i.e., **no live Kite WebSocket session has actually been runtime-verified against production
  Kite credentials in the evidence reviewed**; verification to date is code-level/unit-test level
  (`KiteBinaryPacketDecoderTest`, `KiteLiveMarketDataProviderTest`, `KiteHistoricalClientImplTest`),
  not an authenticated production feed.
- The full 667/667 main-module regression (and 68/68 `flink-datalake` regression) passed, but this
  covers unit/integration-level correctness, not a live Kite feed/API exercise.

## 9. Known issues / open items

- No application-level checksum re-verification was located independent of the Kite SDK's internal
  exchange call — if a defense-in-depth check is required, confirm whether one exists elsewhere or
  needs to be added.
- `session-validity-buffer`'s precise arithmetic effect is undocumented in code comments reviewed;
  confirm the exact buffer semantics in `KiteAuthServiceImpl` before relying on it operationally.
- The literal Kite historical REST endpoint path is hidden behind the SDK and was not independently
  confirmed.
- No live-credentialed runtime verification of the Kite WebSocket feed was found in the evidence
  reviewed — only unit/code-level verification and a stale-image boot with no active Kite session.

## Configurable live universe

Under `marketdata.subscription.selection.universe`, configure the derivative
`underlyings`, corresponding `spot-symbols` map and `benchmark-symbols`.
Both selectors include every configured underlying's mapped spot in their core
benchmark candidates. Use the benchmark list for additional context, including
India VIX. Candidate eligibility still depends on the active instrument master
and existing broker and selection limits. The map uses the resolved
instrument-master symbol and has no fixed provider token. The bundled defaults retain NIFTY, BANKNIFTY and India
VIX. Both legacy and adaptive selectors consume the same symbol map. The
market-date cutoff uses Asia/Kolkata. Live expiry authority and chain membership
remain tied to the applicable instrument and reference evidence.

A single configured live-gateway process runs the selection and socket
reconciliation. See the [gateway runbook](../09-operations/RUNBOOKS.md#single-live-gateway-and-historical-replicas).
