# Historical market data backfill

The historical backfill runs inside the existing Market Data Service and uses the existing Kite authentication, access-token encryption, instrument-master snapshots, and TimescaleDB candle hypertable.

## Configuration

`marketdata.historical.enabled` gates backfill operations. `marketdata.historical.backfill.max-concurrent-requests` sets the number of instrument jobs that can call the selected provider concurrently. A bounded queue of this size plus `batch-size` applies backpressure when a large discovery request produces many jobs. Kite calls use `marketdata.provider.kite.historical-max-requests-per-second`; Dhan calls use the separately configured `marketdata.provider.dhan.max-requests-per-second`. Both limiters are process-local.

The historical provider remains Kite unless `HISTORICAL_PROVIDER=kite` or `dhan` is explicitly selected. Dhan is disabled by default. To select Dhan, set `marketdata.provider.dhan.enabled=true` and provide `DHAN_ACCESS_TOKEN`, `DHAN_TIMESTAMP_UNIT` (`SECOND` or `MILLISECOND`), `DHAN_TIMESTAMP_EPOCH` (`EPOCH_1980` or `UNIX_1970`), `DHAN_INTRADAY_END_BOUNDARY` (`INCLUSIVE` or `EXCLUSIVE`), `DHAN_REQUEST_TIMEZONE` (a Java zone such as `Asia/Kolkata`), and `DHAN_HISTORICAL_MAX_REQUESTS_PER_SECOND` (1–5). Startup validation rejects incomplete or invalid Dhan configuration. Do not put credentials in checked-in config or logs. Dhan's readiness indicator reports whether the optional adapter is disabled/configured; it performs no external health request and never exposes the token.

Dhan mappings must be explicitly stored in `dhan_historical_instrument_mappings` and are validated against the specified retained S1 instrument-master version using exchange, segment, underlying, symbol, instrument type, expiry, strike, option right, lot size, and tick size where applicable. Provider exchange segments and instrument types must exactly match the chart endpoint's documented enums; currency-specific enums are not supported. Both the canonical token and Dhan's composite security/segment/instrument key are unique. No mapping is seeded; absent, colliding, or stale/identity-mismatched mappings fail closed.

Dhan implementation is limited to the documented daily and intraday chart endpoints. Daily requests use a half-open date range because the documented `toDate` is non-inclusive. Intraday requests are chunked to at most 90 days and require an explicitly configured interpretation of the end boundary. Inclusive mode sends the exclusive end minus one second, without assuming candle alignment; returned candles are filtered to the original half-open window. The adapter sends intraday date-times with whole-second precision; confirm that precision and the selected inclusion semantics with the provider before enabling it.

Response timestamp unit and epoch are separate mandatory settings. `EPOCH_1980` uses `1980-01-01T00:00:00Z`, while `UNIX_1970` uses `1970-01-01T00:00:00Z`; both support seconds or milliseconds. An official OpenAPI `ChartsResponse` describes seconds since 1980; the selected UTC interpretation is explicit because that description does not specify a timezone. The request timezone applies only to serialized request dates. Choose settings based on verified provider semantics, not automatic detection.

Only existing S1 intervals corresponding to Dhan's 1/5/15/60-minute intervals and daily data are supported. Other intervals, continuous requests, and expired derivative contracts are rejected; there is no fallback to Kite. Dhan's documented ATM-relative rolling-options endpoint is not used as arbitrary expired-contract candle lookup. The rate must be configured explicitly and is capped at 5 requests/second per process, matching the generic Data API category ceiling; chart endpoints are tagged as Data APIs, but an endpoint-specific rate is not unambiguously stated. The process-local limiter spaces requests without a multi-request burst. Account-wide and daily limits across processes remain the operator's responsibility.

`max-chunk-days` divides a requested range into smaller requests. Kite's documentation does not publish an interval-specific maximum date range, so this is a conservative operational setting, not a broker-enforced limit. `retry-attempts` applies exponential backoff only to retryable HTTP/server and network/rate-limit failures. Invalid tokens and other broker rejections remain failed until manually resumed.

## Operations

All historical endpoints use the existing authenticated Spring Security boundary (`anyRequest().authenticated()`).

- `POST /api/v1/historical/backfill` submits one token after checking that it exists in a retained instrument-master snapshot and that its symbol matches. The derivative flag is determined from master metadata, not trusted from the request.
- `POST /api/v1/historical/backfill/discover` selects index instruments and/or derivative contracts from retained master snapshots. Request fields are `underlyings`, `includeUnderlying`, `includeOptions`, `includeFutures`, optional `expiries` and `strikes`, `fromTimestamp`, `toTimestamp`, and optional `timeFrame`. Each matched instrument receives an independent durable job and can succeed/fail independently.
- `GET /api/v1/historical/jobs/{jobId}` returns per-instrument progress.
- `GET /api/v1/historical/jobs/{jobId}/failures` lists failed time windows and their last error.
- `POST /api/v1/historical/jobs/{jobId}/resume` retries failed ranges and skips successful ranges. Interrupted submitted/in-progress/partially-failed jobs are resumed after startup when historical access is enabled and a valid Kite session is available.
- `GET /api/v1/historical/coverage/{instrumentToken}?from=...&to=...&timeFrame=...` returns candle count, live/historical source counts, and first/last candle timestamps.
- `GET /api/v1/historical/candles/{instrumentToken}?from=...&to=...&timeFrame=...` queries persisted candles.

There is no pause/cancel endpoint. Historical jobs are not published to Kafka; backfill writes directly to TimescaleDB to avoid replaying large training datasets into the live event stream.

## Persistence and reconciliation

Migration `V7__historical_candle_provenance.sql` adds `data_source` (`LIVE` or `HISTORICAL`), `source_provider` (`LIVE` or `KITE` for current writers), `source_updated_at`, nullable open interest, the derivative marker on job rows, and a unique index for resumable chunk audits. Historical writes upsert by bucket, token, and timeframe. They do not replace a live candle; they may replace a synthetic gap candle. A live candle always supersedes a historical candle at the same key. This preserves existing live ingestion while making repeated backfills idempotent.

Timestamps are parsed from Kite's exchange-offset candle timestamps and persisted as `TIMESTAMPTZ` instants. OI is stored as SQL `NULL` when it was not requested; a reported zero remains zero. OHLC and nonnegative quantity invariants are checked before persistence. Duplicate/out-of-order API records fail their chunk. Potential gaps between returned candles on the same exchange date are logged; the service does not invent replacement prices. The current gap warning is deliberately conservative and does not model every holiday, session boundary, or no-trade interval.

## Kite coverage and limitations

Kite's official [Historical Data API documentation](https://kite.trade/docs/connect/v3/historical/) lists `minute`, `3minute`, `5minute`, `10minute`, `15minute`, `30minute`, `60minute`, and `day` intervals. It documents OHLC, volume, optional OI via `oi=1`, and continuous futures data. The Kite default implementation supports these intervals and requests OI for futures/options.

The same documentation says expired derivative tokens are flushed from the instrument list and must be cached regularly to retrieve expired contract data. This implementation searches all instrument-master snapshots retained in this database and requests candles for each discovered token. It does not reconstruct missing expired-option tokens and does not use continuous futures mode. Continuous retrieval is documented only for NFO/MCX futures and only for daily candles.

Kite describes historical records as spanning “several years,” but does not guarantee a precise retention window for each instrument/interval or expose a documented maximum request range. Therefore this service cannot promise 3–4 years of minute index history or 2–3 years of each futures series without running authenticated coverage checks. It cannot promise any expired individual option history absent a retained token. For those periods/contracts, integrate a licensed external historical derivatives provider through the `HistoricalDataProvider` extension point and preserve provider/source provenance.

Automated tests use mocked Kite and Dhan responses; no real broker API call or coverage run has been performed. Migration `V8__dhan_historical_instrument_mappings.sql` creates the empty Dhan mapping table. It must be applied through the normal deployment migration process; it has not been applied to a running database.
