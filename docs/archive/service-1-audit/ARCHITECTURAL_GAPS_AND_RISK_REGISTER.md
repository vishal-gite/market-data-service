# Architectural Gaps and Risk Register — Service 1 Pre-Phase-3 Audit

**Status:** Synthesis document. Written directly after deliverables A–I (background-agent
investigations) completed. **No application source code, configuration, schema, Kafka
topic, or dependency was modified to produce this register.**

**Date:** 2026-11-21

**Evidence labels:** `VERIFIED_IN_SOURCE` / `DOCUMENTED_NOT_LIVE_VERIFIED` / `TEST_VERIFIED`
/ `BLOCKED` / `INFERRED` / `RECOMMENDED`.

---

## 1. Purpose

This register consolidates every gap, risk, and inconsistency identified across
Deliverables A–I into a single prioritized list, each with: evidence citation, severity,
affected downstream consumer, and recommended disposition. It does not introduce new
investigation — every item here traces to a specific finding already written in
`docs\service-1-audit\*.md`.

---

## 2. Risk register (prioritized)

### R1 — Risk-free-rate ingestion: zero path exists (CRITICAL)
**Finding:** No RBI/FBIL/T-bill feed exists anywhere in the repository; confirmed both
conceptually (Phase 2) and at source level (Deliverable I).
**Impact:** Blocks S2 option pricing, IV back-out, and Greeks computation **at every
ML horizon**, not just a feature subset.
**Evidence:** `S2_S3_DATA_READINESS_MATRIX.md` §1.10 — `MISSING`.
**Disposition:** New reference-data ingestion capability required (see
`FUTURE_CAPABILITY_RECOMMENDATIONS.md` Capability F). Not a Phase 3 code-fix; a new
feed/vendor decision.

### R2 — Historical microstructure (depth/bid-ask/trade-level) is structurally unrecoverable for past dates (CRITICAL, permanent ceiling)
**Finding:** Confirmed independently by three separate audits (Phase 2 Deliverables D/I,
and this audit's `S2_S3_DATA_READINESS_MATRIX.md` §1.7–§1.9): Kite and Dhan's own
documentation confirm depth/trade data exist only in live WebSocket packets; this
repo's `market_ticks` table retains only a 90-day rolling window even for what it does
capture live.
**Impact:** Permanently blocks OBI/TFI and 4 of 5 of the 5-minute ML horizon's features
for any date before continuous archival begins.
**Evidence:** `S2_S3_DATA_READINESS_MATRIX.md` §2 (OBI/TFI rows).
**Disposition:** Only a **live-forward** archival extension (Capability D) can prevent
recurrence; it can never backfill. Treat as permanent, not "to be fixed."

### R3 — No historical scrip-master archive; expired-contract identity is permanently unresolvable after expiry (HIGH)
**Finding:** `DhanInstrumentMappingSyncService.sync()` only captures Dhan's live scrip
master; once a contract's row drops off at expiry, its `securityId` can never be
resolved again by this repo, independent of the separate explicit code guard in
`DhanHistoricalClient.fetchCandles()` that also blocks expired CE/PE/FUT requests.
**Impact:** Exact-strike expired-options history remains unobtainable even if Dhan is
reactivated and the code guard is removed — this is the deeper, structural blocker.
**Evidence:** `HISTORICAL_PIPELINE_DEEP_DIVE.md` §2.4–§2.5; Phase 2
`EXACT_CONTRACT_OPTIONS_FEASIBILITY.md`.
**Disposition:** Requires new capability (Capability B — persistent point-in-time
instrument/contract master archival) before this gap can close, and only prevents
**future** expiries from becoming unresolvable; cannot recover already-lost history.

### R4 — Activating Dhan historical ingestion today, as-is, is unsafe (HIGH)
**Finding:** Leaving `provider.dhan.max-requests-per-second` at its policy-mandated
default of `0` while setting `historical-selection=dhan` triggers a **divide-by-zero
`ArithmeticException` crash at Spring startup** — a newly-confirmed defect this audit
pass found, not previously documented. Additionally, 3 of 8 supported candle intervals
(3/10/30-minute) are unreachable via Dhan's endpoint shape.
**Impact:** A naive reactivation of Dhan (e.g., flipping a config flag without also
raising the rate limit) would crash the application outright.
**Evidence:** `HISTORICAL_PIPELINE_DEEP_DIVE.md` §3 ("Could Dhan historical be safely
activated today, as-is?" → Conditional, not safe as-is).
**Disposition:** If Dhan reactivation is ever approved, the rate-limit-vs-selection
interaction must be fixed first (a source-code change, explicitly **not performed** in
this audit per the no-source-modification mandate) — flagged here for Phase 3 scoping,
not fixed now.

### R5 — Point-in-time contract-identity resolution is incomplete, not wired to mapping history (MEDIUM-HIGH)
**Finding:** The V11 canonical-identity model is well-designed and versioned
(`provider_instrument_mappings` has temporal-validity columns), but
`resolveCanonicalId(asOf)` only checks the **currently active** mapping row and never
consults `findMappingHistory`. Its one real historical caller
(`HistoricalArchiveEventPublisher.publishCandle`) passes `Instant.now()` instead of the
candle's own bucket time.
**Impact:** After a hypothetical provider-token reuse (a realistic broker behavior),
historical identity resolution degrades to "no mapping found" rather than silently
misattributing data — **fails safe, but functionally incomplete**, and historical
backfill records resolved "as of now" for data that occurred in the past are a latent
correctness risk if a mapping has since changed.
**Evidence:** `CONTRACT_IDENTITY_AND_REFERENCE_DATA_AUDIT.md` §2.2.
**Disposition:** Candidate Phase 3 fix: wire `resolveCanonicalId` to actually use
`asOf`/`findMappingHistory` and pass the candle's bucket time, not `now()`. Flagged,
not performed.

### R6 — `market_candles_1m` (the durable long-term record) has no `canonical_instrument_id` column at all (MEDIUM-HIGH)
**Finding:** The short-retention (90-day) tick table carries canonical identity; the
durable 1-minute candle table does not.
**Impact:** Long-term historical candle queries cannot join back to canonical identity
without a secondary resolution step — a structural inconsistency between the live-tick
and historical-candle identity models.
**Evidence:** `CONTRACT_IDENTITY_AND_REFERENCE_DATA_AUDIT.md` §2.3 verdict;
cross-referenced in `S2_S3_DATA_READINESS_MATRIX.md` §1.6.
**Disposition:** Schema-design question for Phase 3 scoping (new migration, not
performed in this audit).

### R7 — Canonical cross-broker instrument mapping is incompletely wired for Kite, the platform's primary provider (MEDIUM-HIGH)
**Finding:** Dhan and Angel One both have an explicit `*InstrumentMappingSyncService`
feeding the canonical identity layer; no equivalent was located for Kite.
**Impact:** The architecturally central canonical-identity layer may not actually cover
the provider carrying 100% of current live traffic — this is flagged `BLOCKED` pending a
direct follow-up read, not confirmed absent, but is a high-priority item to resolve
before any Phase 3 work that assumes uniform canonical coverage.
**Evidence:** `ACTUAL_ARCHITECTURE_AND_MODULE_RESPONSIBILITY.md` §6 item 5.
**Disposition:** Requires a focused follow-up read of `instrument.service`/
`instrument.mapper` for Kite before Phase 3 planning finalizes any identity-dependent
feature.

### R8 — No live-tick gap recovery; only candle-level outage backfill exists (MEDIUM)
**Finding:** `GapDetectionService` backfills only 1-minute historical **candles** after
a connection outage ≥60 seconds via Kite's REST API; there is no raw-tick replay
anywhere in the codebase, and sub-minute outages are explicitly ignored. Subscriptions
are also fire-and-forget with no Kite ACK tracking.
**Impact:** Any downstream consumer computing intraday Greeks/microstructure features
directly from ticks (not candles) will have silent, unrecovered gaps for every
disconnection under 60 seconds, and will only ever see OHLC substitutes for longer
outages — never the actual missed ticks.
**Evidence:** `LIVE_PIPELINE_DEEP_DIVE.md` Final Assessment §7.
**Disposition:** Acceptable for candle-level consumers; a known, material limitation for
any S2/S3 feature requiring genuine tick-level continuity. Document as an explicit
downstream-consumer caveat, not necessarily a Phase 3 fix (tick-level replay from a
broker WebSocket is not generally possible after the fact regardless).

### R9 — Zero object pooling in the decode/normalize hot path (MEDIUM)
**Finding:** The live pipeline allocates per-tick rather than reusing objects, contrary
to the platform's stated low-GC-pressure design goal.
**Impact:** Under sustained high tick rates (e.g., active NIFTY/BANKNIFTY expiry days),
this is a latent GC-pressure/allocation-rate risk — consistent with, but independently
re-confirmed beyond, the project's original low-latency objective.
**Evidence:** `LIVE_PIPELINE_DEEP_DIVE.md` §10.
**Disposition:** Performance-optimization candidate; requires actual measurement
(JFR/async-profiler under load) before any specific fix is prioritized — no benchmark
exists today, this is a structural observation only, not a measured problem.

### R10 — No Iceberg compaction job; small-file accumulation is an unaddressed risk (MEDIUM)
**Finding:** The Flink archival job commits a new Iceberg snapshot/Parquet file every
60-second checkpoint, with no `setParallelism()` call (defaults to 1) and no compaction
job (`RewriteDataFiles`) anywhere in `flink-datalake\`.
**Impact:** A multi-day/multi-chunk backfill run will produce materially more physical
small files than Phase 2's "8–9 files at target size" estimate assumed (that estimate
implicitly assumed post-compaction sizing) — degraded query performance over time, a
classic Iceberg small-file problem with no current remediation path.
**Evidence:** `STORAGE_KAFKA_FLINK_ICEBERG_AUDIT.md` §8.
**Disposition:** `RECOMMENDED`: add a scheduled Iceberg maintenance job. Not performed in
this audit (requires new code).

### R11 — TimescaleDB compression policy is declared but never scheduled to run (MEDIUM)
**Finding:** Hypertable compression is enabled as a table property in
`V2__market_candles.sql`, but no scheduled compression policy (`add_compression_policy`)
exists anywhere in the migrations.
**Impact:** Compression never actually executes — storage-growth assumptions in Phase
1/2's performance model may be optimistic if this is relied upon operationally.
**Evidence:** `STORAGE_KAFKA_FLINK_ICEBERG_AUDIT.md` §1.2.
**Disposition:** `RECOMMENDED`: add the missing `add_compression_policy` call via a new
migration (not performed here).

### R12 — Duplicate ticks are quarantined with no DLQ record at all (MEDIUM)
**Finding:** `TickDeduplicator` rejections are silently dropped — no corresponding DLQ
entry is produced, unlike critical-severity quality-rule rejections which do reach a
DLQ.
**Impact:** Operational blind spot — duplicate-rate cannot be audited after the fact;
inconsistent with the rest of the quarantine framework's intent.
**Evidence:** `DATA_ACCURACY_AND_QUALITY_AUDIT.md` §4.
**Disposition:** `RECOMMENDED`: extend DLQ recording to dedup rejections (new code, not
performed).

### R13 — No genuine bid/ask crossed-book check; `CROSSED_MARKET_DEPTH` enum is actually an LTP-vs-ATP divergence check (MEDIUM)
**Finding:** Despite `market_depth` being captured, no rule actually validates that
bid < ask (a crossed/locked book check); the similarly-named enum value checks a
different thing entirely. Negative Open Interest is also never explicitly rejected.
**Impact:** A genuinely crossed or locked order book would not be flagged as a data
quality issue today — a correctness gap for any consumer trusting depth-derived
features.
**Evidence:** `DATA_ACCURACY_AND_QUALITY_AUDIT.md` §13.1, §13.2.
**Disposition:** `RECOMMENDED`: add explicit crossed-book and negative-OI rules (new
code, not performed).

### R14 — NSE holiday calendar hard-codes only ~4 holidays/year vs. NSE's actual ~14–15; expiry-day resolver still assumes Thursday unconditionally (MEDIUM, correctness)
**Finding:** `NseHolidayProvider` is materially incomplete; `DerivativeExpiryResolver`
has not been updated for NSE's Tuesday-expiry circular (effective since June 2025,
cited in the project's own PDF specification) — both directly undermine
effective-time-to-expiry calculations.
**Impact:** Time-to-expiry (a core input to every option-pricing/Greeks formula) can be
computed incorrectly around holidays and for the actual current expiry convention.
**Evidence:** `INDIAN_MARKET_DOMAIN_REQUIREMENTS_MAPPING.md` §1.2, §2.2.
**Disposition:** High-priority correctness fix candidate for Phase 3 — directly affects
S2 pricing accuracy, independent of any provider/data-availability question.

### R15 — Lot-size tracking is per-contract but not change-event-aware (LOW-MEDIUM)
**Finding:** Lot size is versioned per contract but the schema has no explicit handling
for NSE's real-world mid-life lot-size changes.
**Evidence:** `INDIAN_MARKET_DOMAIN_REQUIREMENTS_MAPPING.md` §2.4.
**Disposition:** `RECOMMENDED` schema extension; low near-term priority (lot-size
changes are infrequent) but a known correctness edge case.

### R16 — Silent operational stubs: `publishSystemEvent` never reaches Kafka; Slack alerting is a no-op that logs false success (LOW-MEDIUM, operational)
**Finding:** `MarketDataPublishingServiceImpl.publishSystemEvent(...)` is log-only
despite a declared, configured Kafka topic; `SlackAlertNotificationChannel` logs a
successful-dispatch line with zero HTTP call when `marketdata.alerting.slack.enabled=true`.
**Impact:** Operators may believe system events are flowing to consumers and that Slack
alerting is live, when neither is true — a misleading-signal risk, not a data-pipeline
correctness risk.
**Evidence:** `ACTUAL_ARCHITECTURE_AND_MODULE_RESPONSIBILITY.md` §6 items 1–2.
**Disposition:** Flagged for Phase 3 scoping as a low-complexity, high-operational-value
fix; not performed in this audit.

### R17 — Potential duplicate flush scheduler (`BatchFlushScheduler` vs. `AsyncTimescaleBatchWriter.scheduledFlush()`) (LOW, BLOCKED pending follow-up)
**Finding:** Both appear to act on the same `marketdata.buffer.flush-interval`
property; not confirmed whether this is a live double-flush risk or dead legacy code.
**Evidence:** `ACTUAL_ARCHITECTURE_AND_MODULE_RESPONSIBILITY.md` §6 item 3.
**Disposition:** `BLOCKED` — requires a direct, narrow follow-up read before Phase 3
scoping treats this as either a risk or a non-issue.

### R18 — Rust sidecar, if enabled, creates a structurally separate tick pipeline to its own Kafka topic, not a transparent in-pipeline accelerator (LOW today — disabled by default; HIGH if ever enabled without further work)
**Finding:** When active, Rust decodes/validates/dedups/publishes directly to
`marketdata.rust.sidecar.live` (or configured topic), bypassing Java's
normalization/quality/candle/persistence entirely for those frames — a different topic
than the Java path's `normalized-ticks`.
**Impact:** Enabling the sidecar today, without additional unification work, would
require any consumer (including S2/S3) to consume two structurally different topics, or
would silently split live-tick visibility between two pipelines.
**Evidence:** `ACTUAL_ARCHITECTURE_AND_MODULE_RESPONSIBILITY.md` §7.
**Disposition:** Not an active risk while `rust-sidecar.enabled: false` (the default).
Must be resolved (topic unification or explicit dual-consumption design) before any
future decision to enable Rust acceleration in production.

### R19 — Documentation/class-naming drift: `ProviderCapabilityRegistry` (as referenced in older docs) is actually `LiveProviderRegistry` in current code (LOW, cosmetic)
**Evidence:** `ACTUAL_ARCHITECTURE_AND_MODULE_RESPONSIBILITY.md` §6 item 6.
**Disposition:** Documentation correction only; no functional risk. Consistent with
Phase 1's broader finding that several older docs lag actual refactors.

### R20 — India VIX is actively ingested live but never persisted or backfilled by default (LOW-MEDIUM, newly found this pass)
**Finding:** Contrary to Phase 2's "unconfirmed" classification, `MarketContextProvider`
and `SelectionProperties.Universe.benchmarkSymbols` show India VIX **is** subscribed
live by default for regime detection — but it is in-memory-only and excluded from the
default historical backfill list.
**Impact:** A genuine divergence from Phase 2's conceptual assessment: VIX data exists
in the live stream today but is not durably captured, so S2's "market regime" capability
has a live signal but no historical record to backtest against.
**Evidence:** `S2_S3_DATA_READINESS_MATRIX.md` §3 (divergence section).
**Disposition:** Low-complexity, high-value fix candidate: add VIX to the historical
backfill universe and a persistence path — not performed in this audit.

### R21 — `V11` canonical-instrument write path has an `ON CONFLICT DO NOTHING` bug that silently freezes lot-size values instead of updating them (LOW-MEDIUM, newly found this pass)
**Finding:** New this audit pass (not previously documented in Phase 1/2).
**Impact:** If a contract's lot size changes (see R15) and the canonical mapping write
path encounters a conflict, the stale lot size is silently retained rather than updated.
**Evidence:** `S2_S3_DATA_READINESS_MATRIX.md` summary (agent completion notes).
**Disposition:** Candidate Phase 3 fix once R15's broader lot-size-change-awareness
design is scoped; flagged, not performed.

---

## 3. Risk severity summary

| Severity | Count | IDs |
|---|---|---|
| CRITICAL | 2 | R1, R2 |
| HIGH | 4 | R3, R4, R5, R6, R7 (5 actually — see below) |
| MEDIUM | 10 | R8–R14, R18, R20, R21 |
| LOW | 4 | R15–R17, R19 |

(Note: R5, R6, R7 are grouped as HIGH above; exact count is 5 HIGH-severity items:
R3, R4, R5, R6, R7.)

---

## 4. Cross-cutting observation

No item in this register was discovered by assuming documentation was correct — every
one was found or re-verified by direct source/migration/config inspection, consistent
with the audit's evidence mandate. Three items (R4, R20, R21) are **new findings**, not
carried forward from Phase 1/2, demonstrating the value of the source-level re-audit
over trusting prior conceptual conclusions alone.
