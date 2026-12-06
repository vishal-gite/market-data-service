# Provider Capability Matrix (Current Source, Re-verified)

This matrix is derived directly from current source code (not solely inherited from prior
documentation). Each row cites the authoritative code location. See the per-provider documents
for full detail and caveats: [`KITE_CONNECT_INTEGRATION.md`](./KITE_CONNECT_INTEGRATION.md),
[`DHAN_INTEGRATION.md`](./DHAN_INTEGRATION.md), [`ANGEL_ONE_INTEGRATION.md`](./ANGEL_ONE_INTEGRATION.md).

## 1. Activation / live-broker policy

| Provider | Registered as `LiveMarketDataProvider`? | `live-feed-enabled` default | Can be *the* active live broker today? |
|---|---|---|---|
| Kite | Yes (`KiteLiveMarketDataProvider`) | n/a (always active; no enable flag) | **Yes — fixed policy** |
| Dhan | Yes (`DhanLiveMarketDataProvider`) | `false` | No — `LiveMarketDataProvider.current()` always returns `ProviderName.KITE` |
| Angel One | Yes (`AngelOneLiveMarketDataProvider`) | `false` | No — same fixed policy as Dhan |

Source of truth: `../../src/main/java/com/marketdata/instrument/canonical/LiveMarketDataProvider.java`
(`current()` hardcodes `ProviderName.KITE`) and
`../../src/main/java/com/marketdata/connectivity/provider/LiveProviderRegistry.java` (dynamic
Spring-bean discovery, no hard-coded allowlist — a provider is *registered* independent of whether
it is the *active* broker).

Historical-provider selection is **independent** and configurable:
`marketdata.provider.historical-selection` (default `kite`; `dhan` is also valid per
`@ConditionalOnProperty` on `DhanHistoricalClient`). Angel One has no historical client to select.

## 2. Live data

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Live WebSocket adapter implemented | Yes | Yes | Yes |
| `capabilities().liveMarketDataSupported()` | `true` | `false` (unverified) | `false` (unverified) |
| Binary tick decoding location | Java (`KiteBinaryPacketDecoder`) | Rust sidecar (no Java decoder) | Rust sidecar (no Java decoder) |
| Subscribe/unsubscribe ack from provider | None (inferred from tick flow) | JSON request/response, no formal ack confirmed | JSON request/response, no formal ack confirmed |
| Heartbeat | Shared `HeartbeatMonitor` | Shared `HeartbeatMonitor` | Text `"ping"`/`"pong"` + shared monitor |
| Max WebSocket connections (configured) | 1 (`@Max(3)`) | 5 | 1 (vendor cap documented as 3) |
| Max tokens/connection (configured) | 3000 | 5000 | 1000 |
| Max depth levels decoded | 5 (bid+ask) | 0 (not decoded in Java) | 5 via Snap Quote mode (mode 4/20-level not decoded) |

## 3. Historical data

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Historical client implemented | Yes (`KiteHistoricalClientImpl`) | Yes (`DhanHistoricalClient`) | **No client exists** |
| `historicalDataSupported` | `true` | configurable/active when selected | `false` |
| Supported intervals | Per `HistoricalInterval` enum (via Kite SDK) | MINUTE, FIVE_MINUTE, FIFTEEN_MINUTE, SIXTY_MINUTE, DAY (no 25-min) | n/a |
| Rate limit | 3 req/sec (`historical-max-requests-per-second`) | Configurable, default `0` (`max-requests-per-second`) | n/a |
| OI in historical response | Yes (`fetchOpenInterest` flag) | Yes (`oi` field, validated) | n/a |
| Continuous-contract requests | Supported via SDK `continuous` flag | **Explicitly rejected** | n/a |
| Exact-contract (expired option) history | Unverified/undocumented limitation (per prior capability matrices) | **Explicitly blocked** by source guard (expired CE/PE/FUT rejected before API call) | n/a |
| ATM-relative rolling options history | n/a (not Kite's product shape) | **Not implemented** (`/v2/charts/rollingoption` absent from source) | n/a |
| Historical option-chain snapshot | Not supported | Not supported | n/a |

## 4. Instrument types supported (instrument master coverage)

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Equity | Yes | Yes (`NSE\|E`→`NSE_EQ`) | Yes |
| Futures | Yes | Yes (`NSE\|D`→`NSE_FNO`) | Yes (subject to parser's supported-exchange list) |
| Options (CE/PE) | Yes | Yes | Yes (subject to parser's supported-exchange list) |
| Indices | Yes (index quote packet type decoded live) | Parser recognizes `IDX_I` rows | Not independently confirmed in this pass |
| Instrument master source | Zerodha instrument dump (exact URL not independently confirmed — see Kite doc) | CSV, `instruments-url` (default `images.dhan.co/api-data/api-scrip-master.csv`) | JSON, `instruments-url` (default `margincalculator.angelone.in/.../OpenAPIScripMaster.json`) |

## 5. Authentication mechanism

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Mechanism | OAuth-style: login URL → `request_token` → SDK `generateSession()` → `access_token` | Static, manually generated access token + client ID (no OAuth) | `loginByPassword` (client code + PIN + TOTP) → JWT + refresh token + feed token |
| Refresh | None — requires fresh interactive login | None — static token must be manually regenerated in Dhan console | `refresh()` method exists but normal path re-logs-in; session expires at next IST midnight |
| Token persistence | Encrypted (AES), persisted via `AccessTokenRepository`/Postgres | Held in configuration (static); no app-side rotation | **In-memory only**, no DB persistence |
| Scheduled validity checks | `AuthSessionScheduler` (pre-market 08:30 IST + every 15 min 09:00–15:00 IST) | None found | None found beyond in-flow expiry checks |

## 6. Rate limits (as configured/documented in source)

| | Kite | Dhan | Angel One |
|---|---|---|---|
| Historical REST | 3 req/sec | Configurable (`max-requests-per-second`, default `0`) | n/a (no historical client) |
| Live WebSocket subscribe pacing | Not separately rate-limited beyond token budget | Not separately rate-limited beyond token budget | Self-imposed conservative `1 req/sec` constant (`CONSERVATIVE_LIVE_REQUESTS_PER_SECOND`), explicitly **not** a documented Angel One limit |
| Vendor-documented WS connection/token caps | 1 WS / 3000 tokens (configured) | 5 WS / 5000 tokens/connection | 3 WS / 1000 tokens/session (documented; configured conservatively as 1/1000) |

## 7. Summary verdict

| Provider | Live data | Historical data | Instrument master | Active today |
|---|---|---|---|---|
| **Kite** | Full (decoded in Java) | Full (REST via SDK) | Yes | **Yes — fixed live broker** |
| **Dhan** | Partial (transport only; decoding delegated to Rust sidecar, unverified live) | Partial (ordinary candles only; no expired-option or rolling-option history) | Yes | No (disabled by default; policy-blocked from live role) |
| **Angel One** | Partial (transport only; decoding delegated to Rust sidecar, unverified live) | **None** | Yes | No (disabled by default; policy-blocked from live role) |

## 8. Known documentation staleness identified during this pass

The following prior documents contain claims contradicted by current source and should be treated
as historical/superseded rather than current fact:
- `../S1_PROVIDER_CAPABILITY_MATRIX.md` and `../service-1-phase4/PHASE_4_PROVIDER_CAPABILITY_MATRIX.md`
  claim "no Angel One code exists" / zero live-feed or instrument-master implementation — contradicted
  by `AngelOneLiveMarketDataProvider`, `AngelOneWebSocketConnectionManager`,
  `JavaNetAngelOneWebSocketClient`, `rust/angel-decoder`, `AngelOneInstrumentProvider`, and
  `AngelOneScripMasterParser`, all present in current source.
- `../S1_PROVIDER_CAPABILITY_MATRIX.md` additionally states "no live Dhan WebSocket adapter
  exists" — contradicted by `DhanLiveMarketDataProvider`, `DhanWebSocketConnectionManager`, and
  `JavaNetDhanWebSocketClient`.
