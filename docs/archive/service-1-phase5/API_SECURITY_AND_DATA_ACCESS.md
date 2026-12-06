# API Security and Data Access (Final)

Resolves Correction Item E. Grounded in confirmed findings: Spring Security **is** configured (`WebSecurityConfig`, `ServiceApiTokenFilter`), contradicting the prior document's "unverified" framing.

## 1. Current state (confirmed)

- All non-exempt endpoints require authentication (`.anyRequest().authenticated()`); exemptions are only `/actuator/**`, `/api/v1/auth/kite/**`, and API docs.
- `ServiceApiTokenFilter` authenticates any caller presenting the correct shared bearer token as principal `service-client`. **One shared secret, no per-service identity, no scopes/roles.**
- CORS is disabled (irrelevant to server-to-server S2/S3 calls; relevant only if a browser-based admin UI is ever added — out of scope).
- No rate limiting on REST endpoints exists.

## 2. Phase 5 endpoint surface — four distinct categories, four distinct exposure rules

| Category | Example endpoint | Auth | Data path |
|---|---|---|---|
| **Dataset metadata/discovery** | `GET /api/v1/research-datasets`, `GET /api/v1/research-datasets/{id}/revisions` | Existing `ServiceApiTokenFilter` (shared token) — sufficient, low sensitivity (metadata only) | Postgres only (§ new tables) |
| **Quality/coverage status** | `GET /api/v1/research-datasets/{id}/revisions/{rev}/constituents?status=MISSING_RECOVERABLE` | Existing shared token | Postgres only |
| **Bounded OHLCV/OI query** | `GET /api/v1/research-datasets/{id}/candles?instrument=...&timeframe=15m&from=...&to=...` with a **hard server-enforced cap** (e.g. max 90 days or max N rows, whichever binds first; exact cap is an implementation parameter, not a business decision) | Existing shared token | Direct bounded Iceberg read (Iceberg Java API `TableScan`, partition+column pruned), executed in-request, response streamed as JSON or compact binary (format decision, not pre-committed here) |
| **Large dataset export** | `POST /api/v1/research-datasets/{id}/exports` → returns export job id; `GET /api/v1/research-datasets/{id}/exports/{jobId}` → status + presigned download URL when ready | Existing shared token for the API calls; the **presigned URL itself** is a time-limited, scoped Garage credential generated per-export, never the service's own long-lived Garage credentials | Async job (new `dataset_processing_jobs` row, `job_type = EXPORT`) writes Parquet to Garage, then issues a presigned GET URL with a short TTL (e.g. 1 hour) |

**No endpoint ever returns:** Iceberg catalog JDBC connection string/credentials, raw Garage access key/secret, internal storage paths/bucket names, or the Postgres connection used by the Iceberg JDBC catalog. This is enforced by construction — all of these categories are served by application-layer code that itself holds those credentials server-side; none are echoed to callers.

## 3. Authorization scoping — current limitation, explicit decision

Because the shared-token scheme cannot distinguish S2 from S3 from any other caller (G13), Phase 5 does **not** attempt fine-grained authorization (e.g. "S3 may not see raw OHLCV, only derived features") in this phase — that would require introducing per-caller identity, which is a cross-cutting platform change beyond this phase's charter. All four endpoint categories above are gated identically (any valid service token). This is recorded as a known, accepted limitation (see decision register D4), not silently resolved as "good enough forever."

## 4. Large-result handling

- Bounded OHLCV/OI endpoint: enforced cap returns `400 Bad Request` (not a partial/truncated silent response) if the requested range/row count would exceed the cap, with a message directing the caller to use the export endpoint instead — never silently truncates data, which would be a correctness hazard for a financial dataset.
- Export endpoint: fully asynchronous, polling-based status; large files are written directly to Garage from the Flink/batch export job (not buffered through the Spring app's memory), and only a URL is returned through the API.

## 5. Pagination

Dataset metadata/discovery and constituent-listing endpoints use standard offset/keyset pagination (keyset preferred, on `(trading_date, instrument_token)` or `(revision_number)` as applicable) consistent with existing controller conventions in the codebase (pattern to be confirmed against `HistoricalController`'s existing pagination approach at implementation time, not re-invented).

## 6. What remains open (owner approval required)

- Exact numeric caps for the bounded-query endpoint (rows/time-range) — operational tuning decision, not an architectural one; propose starting conservative (e.g. 30 days per request) and loosen based on measured latency.
- Export file retention window in Garage (D3 in the decision register) — business/cost decision.
- Whether per-service token scoping is ever introduced — explicitly deferred, not decided here.
