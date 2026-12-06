# R1 — Risk-Free Rate Reference Data Ingestion: Target Design (DESIGN-ONLY, NOT IMPLEMENTED)

**Status:** DESIGN-ONLY. No migration, service, or scheduled job has been created for
this task. Per the audit's own disposition (`ARCHITECTURAL_GAPS_AND_RISK_REGISTER.md`
R1, `FUTURE_CAPABILITY_RECOMMENDATIONS.md` Capability F) this is explicitly **"Not a
Phase 3 code-fix; a new feed/vendor decision."** No externally-sourced vendor, license,
or data feed has been selected or validated in this or any prior phase — a specific
source choice here would be an `INFERRED`/fabricated assumption, which the master
execution prompt prohibits. This document exists to give Phase 3 a concrete,
reviewable target design so that implementation can start immediately once a source is
approved, without blocking on that approval today.

## 1. Problem statement

S2 (Market Analytics) requires a continuously-compounded annual risk-free rate `r` for
every option-pricing (Black-Scholes/CRR), implied-volatility back-out, and Greeks
calculation, at every ML horizon (5m/15m/30m/60m). `VERIFIED_IN_SOURCE`: no table,
repository, service, or scheduled job anywhere in this codebase ingests, stores, or
serves such a rate today (confirmed by this audit's Deliverable I and the original
Phase 1 `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` §2.3, "RECOMMENDED ... never
applied"). This is the single highest-priority CRITICAL gap in the risk register.

## 2. Candidate sources (NOT YET SELECTED — `BLOCKED — VENDOR DECISION PENDING`)

In India, the conventional proxies for the risk-free rate used in options pricing are:

| Source | What it publishes | Access mechanism | Status |
|---|---|---|---|
| FBIL (Financial Benchmarks India Pvt Ltd) | 91-day T-Bill yield, MIBOR-OIS curve | Daily published rate sheet (web/PDF/CSV, licensing terms unconfirmed) | `BLOCKED — VENDOR DECISION PENDING` |
| RBI | Weekly/auction T-Bill cut-off yields | RBI website / Weekly Statistical Supplement | `BLOCKED — VENDOR DECISION PENDING` |
| CCIL (Clearing Corporation of India) | Overnight MIBOR, T-Bill/OIS curve | Market data subscription (likely paid) | `BLOCKED — VENDOR DECISION PENDING` |

No licensing, rate-limit, authentication, or data-quality characteristics of any of
these sources have been investigated in this or any prior phase. **Do not select one
of these without an explicit, separate vendor/licensing review** — this table is
provided only to frame the decision, not to pre-approve any option.

## 3. Proposed schema (additive, carried forward from Phase 1 `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` §2.3)

```sql
CREATE TABLE risk_free_rate_reference (
    effective_date   DATE NOT NULL,
    tenor_days       INTEGER NOT NULL,
    rate_pct         NUMERIC(8,5) NOT NULL,
    source           VARCHAR(32) NOT NULL,  -- e.g. 'FBIL_TBILL_91D', 'FBIL_MIBOR_OIS'
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (effective_date, tenor_days, source)
);
```

Design notes:
- `(effective_date, tenor_days, source)` as primary key allows multiple tenors
  (e.g. overnight, 91-day) and multiple sources to coexist for reconciliation, without
  forcing a single-source assumption prematurely.
- No foreign key to `canonical_instruments`: this is a market-wide reference curve, not
  an instrument-scoped series.
- `source` is a free-text tag rather than an enum so a vendor change does not require a
  schema migration.
- This would be introduced as a new additive Flyway migration (next available version
  number after `V13`) **only once a source is approved** — not created in this task.

## 4. Proposed service boundary

Per the master prompt's mandatory service boundaries, this is a **reference-data
ingestion concern that stays in S1** (it is a published time series, not a pricing
computation): S1 ingests and stores the raw rate curve; S2 remains the sole consumer
and the sole owner of what `r` and tenor-interpolation strategy a given pricing formula
actually uses. S1 must not compute or select an effective rate for a specific
option's time-to-expiry — that selection logic belongs to S2.

Proposed new components (none created in this task):
- `RiskFreeRateProvider` interface (analogous to the existing
  `HistoricalMarketDataProvider`/`InstrumentProvider` abstractions) with a single
  adapter implementation per approved source.
- `RiskFreeRateIngestionService` — downloads/parses the daily publication and upserts
  into `risk_free_rate_reference`, idempotent on the primary key (mirrors the existing
  `DhanInstrumentMappingSyncService`/`KiteInstrumentMappingSyncService` upsert pattern
  established this session).
- A daily `@Scheduled` job (mirroring the `ProviderInstrumentMappingSyncScheduler`
  pattern added for R1's sibling Capability B/C task this session) to re-ingest the
  published rate after the source typically publishes it.
- A read-only query method (e.g. `findRateAsOf(date, tenorDays)`) exposed via a new
  Service-1 REST endpoint or Kafka reference-data topic, for S2 to consume — the exact
  transport (REST pull vs. Kafka compacted topic) is an open question to resolve
  alongside the vendor decision, since it affects whether S2 needs point-in-time
  as-of-date correctness guarantees similar to R5's canonical-mapping fix.

## 5. Explicit non-goals for this task

- No vendor is selected.
- No migration is created or applied.
- No service, scheduler, or REST endpoint is implemented.
- No credentials are requested, fabricated, or assumed.
- No dividend/corporate-action table (`HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` §2.4,
  also RECOMMENDED and also currently absent) is addressed here; it is a related but
  separate gap, not part of R1.

## 6. Exit criteria to leave design-only status

1. A specific vendor/source is chosen and its licensing/access terms are confirmed
   (human/architecture-board decision, outside this audit's and this task's scope).
2. Credentials or a public-access mechanism for that source are provisioned.
3. Only then should the migration, `RiskFreeRateProvider` adapter,
   `RiskFreeRateIngestionService`, scheduler, and S2-facing read API be implemented as
   a dedicated, separately-tested Phase 3 (or later) task.

## 7. Disposition

`RECOMMENDED` design captured; R1 remains **CRITICAL and open** pending an external
vendor decision outside this codebase's and this audit's control. No code change was
made for this task, consistent with the audit's own R1 disposition.
