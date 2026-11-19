# S1 Provider Capability Matrix

Source of truth is `com.marketdata.connectivity.provider.ProviderCapabilityRegistry`
(new this session, unit-tested). This document is a human-readable mirror of that
registry — if they ever disagree, the code (and its passing tests) wins.

| Capability | Kite Connect | DhanHQ v2 | Angel One SmartAPI |
|---|---|---|---|
| Live WebSocket market data | **IMPLEMENTED** | NOT IMPLEMENTED | NOT IMPLEMENTED |
| Historical REST candles | **IMPLEMENTED** | **IMPLEMENTED** (deactivated by operator policy — DhanHQ must not be activated per mandate) | NOT IMPLEMENTED |
| Independent instrument master | **IMPLEMENTED** | NOT IMPLEMENTED (resolved via a mapping table against the Kite master) | NOT IMPLEMENTED |
| Authentication flow | **IMPLEMENTED** (`KiteConnectAuthProvider`, login URL + token exchange) | N/A (historical client uses a static access token, no login/refresh flow implemented) | NOT IMPLEMENTED |
| Max WebSocket connections | 3 (Kite Connect documented limit; enforced by `ApplicationProperties.Kite.maxWebsocketConnections` validation, `@Max(3)`) | N/A | N/A |
| Max tokens/connection | 3000 (Kite Connect documented limit; enforced by `@Max(3000)`) | N/A | N/A |
| Max depth levels decoded | 5 (Kite full-mode packets) | N/A | N/A |
| Exchanges targeted | NSE, BSE, NFO, BFO, MCX | NSE, BSE, NFO, BFO, MCX (historical only) | None (no code) |
| Rate limiting | `historicalMaxRequestsPerSecond` (1–10, Kite historical REST) | `DhanRequestRateLimiter`, 1–5 req/s (`ApplicationProperties.Dhan.maxRequestsPerSecond`) | N/A |

## Verification method

- Kite and Dhan rows: derived directly from existing, compiling, tested source code
  (`src/main/java/com/marketdata/auth`, `connectivity`, `instrument`, `historical`) and
  the validated configuration ranges in `ApplicationProperties`.
- Angel One row: confirmed via repository-wide search (`grep -i angel|smartapi`) —
  zero matches in `src/main`. Nothing to report beyond "not implemented."

## What this matrix explicitly does NOT claim

- It does not claim any broker's packet decoder has been verified against a live
  production feed this session (no new live-market trace was captured).
- It does not claim Dhan's documented 20/200-level depth facilities, OI/previous-OI
  fields, or live ticker/quote/full packet modes have been implemented, evaluated, or
  benchmarked — they have not, because no live Dhan WebSocket adapter exists.
- It does not claim Angel One's SmartAPI WebSocket 2.0, sequence-number semantics, or
  feed-token lifecycle have been evaluated — no Angel code exists to evaluate.

## Next verified step before implementing a second live broker

Before writing a Dhan or Angel live WebSocket adapter, the responsible engineering
sequence is:
1. Obtain sandbox/API credentials and capture real packet fixtures (cannot be
   fabricated — Part 12 rule 14/15).
2. Implement the provider-specific decoder against those fixtures with golden-file
   tests (per the mandate's Phase 6 requirement), not shared Kite decoding logic.
3. Only then extend `ProviderCapabilityRegistry` to flip the relevant flags to `true`.
