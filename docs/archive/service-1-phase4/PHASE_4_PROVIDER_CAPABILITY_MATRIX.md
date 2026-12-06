# Phase 4 — Provider Capability Matrix (Kite Connect, DhanHQ, Angel One SmartAPI)

**Purpose:** Establish, with citations, what historical/microstructure market data is actually obtainable from each provider, so Phase 4 scope is bounded by reality rather than assumption. This supersedes/updates (does not duplicate) `docs/HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md`, `docs/service-1-audit/HISTORICAL_MICROSTRUCTURE_PROVIDER_ANALYSIS.md`, `docs/DHAN_HISTORICAL_API_COVERAGE.md`, `docs/EXACT_CONTRACT_OPTIONS_FEASIBILITY.md` — those remain the detailed references; this is the Phase 4 consolidated decision input.

**Confidence note:** Kite and Dhan are substantiated with official/semi-official sources fetched this session. Angel One's official docs portal (`smartapi.angelone.in/docs`) is a JavaScript single-page app that could not be read in this environment; most Angel One figures below are therefore `UNVERIFIED` and sourced only from the official SDK code (`github.com/angel-one/smartapi-python`), which confirms endpoints exist but not their limits.

---

## Comparison matrix

| # | Question | Kite Connect | DhanHQ | Angel One SmartAPI |
|---|---|---|---|---|
| 1a | Candle timeframes | `minute, 3minute, 5minute, 10minute, 15minute, 30minute, 60minute, day` — **VERIFIED** (`kite.trade/docs/connect/v3/historical/`) | Intraday `1, 5, 15, 25, 60` min + separate daily endpoint; no 3/10/30-min — **VERIFIED** (OpenAPI spec + `dhanhq-skills/references/market-data.md`) | `getCandleData` confirms `ONE_MINUTE`; full enum **UNVERIFIED** |
| 1b | Max window per request | **UNVERIFIED** (no cap stated on fetched page) | Intraday cap **UNVERIFIED**; existing 90-day chunking in repo is a client-side choice, not a documented provider limit. Expired options: 30 days/call (documented) | **UNVERIFIED** |
| 1c | Overall lookback | "spanning back several years," no number — **UNVERIFIED**; day candles on futures can span expired contracts via `continuous=1` | Daily: "back to inception" (OpenAPI). Intraday: "last 5 years for active instruments" per Dhan's own skills repo — conflicts with the OpenAPI summary text "for current day." **Unresolved source conflict — do not hard-code either figure without re-verifying against the live portal.** Expired options: up to 5 years via `rollingoption` | **UNVERIFIED** |
| 2a | Equity & index candles | Any instrument token; index not explicitly called out | `INDEX`/`EQUITY` in instrument enum | By `exchange`+`symboltoken`; index support **UNVERIFIED** |
| 2b | Futures & options (live/current) | Yes, documented example uses `oi=1` | Yes — `FUTIDX, OPTIDX, FUTSTK, OPTSTK, FUTCOM, OPTFUT(,FUTCUR,OPTCUR)` | **UNVERIFIED** for derivatives |
| 2c | Expired futures | Daily only, via `continuous=1` (NFO/MCX); intraday on expired contract **not documented** | No documented expired-futures path | **UNVERIFIED** |
| 2d | **Expired options (exact contract)** | **No documented route.** Docs state expired tokens are effectively unrecoverable unless you cached the instrument master yourself | **ATM-relative only** via `POST /v2/charts/rollingoption` (strike = `ATM`±N bands, not absolute strike/security ID) — **no exact-contract route exists** | **UNVERIFIED** — no evidence of any expired-contract product |
| 2e | Documented way to obtain expired tokens/IDs | **None.** Provider explicitly recommends self-archiving daily instrument master | **None found** in sources read | **None found**; scrip master JSON reflects live contracts only |
| 3 | Open Interest (OI) history | Appended as 7th candle field when `oi=1` (futures & options) | `oi` flag adds `open_interest[]` to daily/intraday/rolling-option responses | Separate endpoint `getOIData` exists (`/historical/v1/getOIData`); parameters/limits **UNVERIFIED** |
| 4 | Index volume (NIFTY/BANKNIFTY spot) | Not addressed in docs — **UNVERIFIED**, do not assume zero or non-zero | Not addressed — **UNVERIFIED** | Not addressed — **UNVERIFIED** |
| 5 | Historical market depth | **Not available.** Candle response has no bid/ask fields; live full-mode has 5 levels only | **Not available** historically; live has 5-level (full feed) and 20/200-level WebSocket variants | **Not available** historically; SDK shows live 20-level `DEPTH` WebSocket mode |
| 6 | Tick/trade-level history | **Not available via REST** — candle-only; ticks only via live WebSocket capture | **Not available** — Dhan `/trades` is the account's own tradebook, not market data | **UNVERIFIED**, no such route found in SDK |
| 7 | Rate limits (historical) | Historical candle endpoint: **3 req/sec** (`kite.trade/docs/connect/v3/exceptions/`) | Data APIs: 5/sec, 100,000/day; Quote: 1/sec (source: Dhan's own GitHub skills repo, secondary-official — not the main docs portal) | **UNVERIFIED** |
| 8 | Storage/redistribution licensing terms | **UNVERIFIED — requires legal review**, ToS not fetched | **UNVERIFIED — requires legal review** | **UNVERIFIED — requires legal review** |

---

## Narrative notes

### Kite Connect
- Candle rows are 6-field arrays (OHLCV) with OI as an optional 7th field when `oi=1`.
- `continuous=1` is the *only* documented expired-contract path, and it is **futures-only, daily-only**. It does not help with expired options.
- Kite's own documentation recommends daily self-archival of the instrument master as the only way to retain historical token mappings — this directly validates the Phase 4 Workstream 2 need for a dedicated snapshot archive (see Current State Analysis §3 gap).

### DhanHQ
- Official prose docs (`dhanhq.co/docs`, `docs.dhanhq.co`) could not be fetched in this environment (blocked / JS-only shell); findings rely on the official OpenAPI spec and Dhan's own GitHub reference repo, which is treated as secondary-official, not primary.
- `rollingoption` is Dhan's only expired-options product. It is **ATM-relative** (`ATM`, `ATM±3`, or `ATM±10` for near-expiry index options) — there is no way to request an arbitrary historical strike/expiry by exact contract identity. This directly constrains Phase 4 Workstream 1: **do not claim exact-contract historical option-chain reconstruction is achievable via Dhan.**
- A timestamp-epoch ambiguity exists between endpoints (historical/intraday documented as "seconds since 1980-01-01"; rolling-option documented as plain unix) — must be verified against a live response before any ingestion code change, not assumed.
- Requires an active "Dhan Data Plan" subscription; absence causes error `806`/`DH-902`.

### Angel One SmartAPI
- No Angel One code currently exists in this repo (confirmed absent from provider adapter package).
- Confirmed from SDK source only: candle route `POST .../historical/v1/getCandleData`, OI route `POST .../historical/v1/getOIData`, base URL `https://apiconnect.angelone.in`, WebSocket modes `LTP_MODE/QUOTE/SNAP_QUOTE/DEPTH` (20-level).
- Everything numeric (windows, lookback, rate limits, full interval enum) is **UNVERIFIED** — requires either a readable browser session against the docs portal or live sandbox credentials to confirm before any Phase 4 implementation batch that depends on Angel One historical data.

---

## Corrections to existing repo docs (update candidates, not applied in this analysis-only session)

1. `DHAN_HISTORICAL_API_COVERAGE.md` / `HISTORICAL_PROVIDER_CAPABILITY_MATRIX.md` assume Dhan intraday is "current day only" and expired options are wholly unavailable — both should be revised: intraday is ranged (up to 5 years per Dhan's own skills repo, conflicting with an older OpenAPI summary line), and `rollingoption` is a real (if limited, ATM-relative) expired-options product.
2. Dhan rate limits (5/sec, 100k/day) are now documented (secondary-official source) where the prior docs stated "no published limit."
3. Angel One has a dedicated `getOIData` endpoint not previously documented in the repo.
4. Angel One has confirmed 20-level live depth (previous repo docs marked this `UNVERIFIED`; it remains unverified only for retrospective/historical depth, not live).
5. Kite's 3 req/sec historical rate limit is now source-confirmed (previously undocumented in repo).

---

## Bottom line for Phase 4 scope

- **Exact-contract expired option historical data is NOT achievable from any of the three providers today.** Dhan's `rollingoption` is the closest approximation and is strike-relative, not exact-contract. This directly limits any Phase 4 claim about "NIFTY/BANKNIFTY historical option chains" — only contracts/timeframes actually captured prospectively by this system (via live ingestion + the Workstream 2 archival gap closure) can ever be reconstructed exactly.
- **No provider offers historical market depth or tick-level trade data.** Any depth/tick history can only come from this system's own **live-forward** capture (Workstream 4), never backfilled.
- **Open interest history is available from all three providers** (differing endpoints/flags) for current/live futures & options, which is a genuine, usable capability for Workstream 1 expansion.
- Several numeric limits (per-request windows for all three, Angel One's full capability set, all licensing terms) remain **UNVERIFIED** and are listed as explicit decisions/verifications required in `PHASE_4_DECISIONS_REQUIRED.md`.
