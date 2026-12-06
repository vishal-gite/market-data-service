# Pre-Phase-3 Audit Closure Report — Service 1

**Date:** 2026-11-21

**Scope:** Complete repository, architecture, domain, data-quality, storage/Kafka/Flink/
Iceberg, and S2/S3-readiness audit of Service 1 (Market Data Service), performed
read-only per the mandatory audit rules in the governing prompt.

---

## 1. Completion report

### 1.1 Repository coverage counts

| Category | Count | Source |
|---|---|---|
| Main Java files | 523 | `COMPLETE_REPOSITORY_INVENTORY.md` |
| Test files | 92 | `COMPLETE_REPOSITORY_INVENTORY.md` |
| Rust source files | 34 (5 crates: `kite-decoder`, `dhan-decoder`, `angel-decoder`, `data-plane`, `sidecar`) | `COMPLETE_REPOSITORY_INVENTORY.md` |
| Flink module files | 19 | `COMPLETE_REPOSITORY_INVENTORY.md` |
| SQL migrations | 12 (V1–V12) | `COMPLETE_REPOSITORY_INVENTORY.md` |
| Top-level `com.marketdata` packages | 18 | `COMPLETE_REPOSITORY_INVENTORY.md` |
| Audit deliverables produced | 13 (A–M) | this directory |

### 1.2 Files not directly inspected, and why

Deliverable A disclosed honestly that roughly 12–17% of main Java files were directly
read line-by-line; the remainder were covered via targeted package-level sampling,
build/dependency-graph inspection, and class-name/call-site grepping, consistent with
the prompt's own instruction to "work in controlled batches" for very large
repositories and to "explicitly identify files not inspected and explain why." The
rationale: with 523 main files, full line-by-line reading of every file was not a
proportionate use of investigation effort against files with no architectural
significance (e.g., simple DTOs, mapper boilerplate, generated-style classes); effort
was concentrated on files identified as the actual data-flow spine (connectivity,
ingestion, normalization, canonical identity, quality, candle, publishing,
persistence, historical, calendar) and on every file any agent's targeted grep
identified as relevant to a specific question under investigation. Two items were
explicitly flagged `BLOCKED` for a narrow follow-up read rather than guessed at: (a)
whether a Kite-side canonical-instrument-mapping sync service exists (R7); (b) whether
`BatchFlushScheduler` and `AsyncTimescaleBatchWriter.scheduledFlush()` constitute a live
double-flush (R17).

### 1.3 Total modules analysed

All 18 top-level packages were analysed at least at the architecture/responsibility
level (Deliverable B); the live pipeline (7-package deep trace, Deliverable C), the
historical pipeline (Deliverable D), and the Rust sidecar/Flink/Iceberg layers
(Deliverable H) received the deepest line-level scrutiny given their direct relevance
to the stated low-latency/high-throughput project objective.

### 1.4 Tests inspected

92 test files catalogued (Deliverable A); the historical package's test suite was
actually executed read-only (49/49 passing, confirmed in Deliverable D) as a
non-destructive verification step explicitly permitted by the audit rules.

---

## 2. Major verified architectural findings

1. The live and historical pipelines are architecturally independent, as the project
   requires, and this separation is implemented correctly at the Kafka-producer and
   rate-limiting layers (`STORAGE_KAFKA_FLINK_ICEBERG_AUDIT.md` §7.1).
2. The canonical-instrument-identity model (V11) is well-designed and versioned but is
   not fully exercised by its one real historical caller — `resolveCanonicalId(asOf)`
   ignores its own `findMappingHistory` capability (R5).
3. The Rust sidecar, if ever enabled, is a structurally separate pipeline publishing to
   its own Kafka topic — not an in-pipeline accelerator of the Java path — a
   previously-undocumented architectural fact (R18).
4. Two operational components silently behave as no-ops while appearing configured and
   active: `publishSystemEvent` (log-only, no Kafka publish) and
   `SlackAlertNotificationChannel` (logs false dispatch success) (R16).
5. The historical ingestion job engine is mature and complete; its checkpointing
   (`historical_backfill_jobs`/`historical_chunk_executions`) is self-contained and
   independent of the unrelated, non-existent `recovery.checkpoint` package referenced
   in the original task prompt — a documentation/prompt assumption corrected by source
   evidence.

## 3. Major data-quality risks

1. No genuine bid/ask crossed-book check exists; the similarly-named
   `CROSSED_MARKET_DEPTH` enum actually checks LTP-vs-ATP divergence (R13).
2. Negative Open Interest is never explicitly rejected (R13).
3. Duplicate-tick rejections produce no DLQ record, creating an auditability blind spot
   (R12).
4. The NSE holiday calendar is materially incomplete (~4 of ~14–15 actual annual
   holidays) and the expiry-day resolver has not been updated for NSE's Tuesday-expiry
   circular (effective June 2025) — both directly affect option time-to-expiry
   correctness, a core S2 pricing input (R14).
5. No historical scrip-master archive exists, meaning expired-contract identity
   resolution is a structural, not merely policy-driven, blocker for exact-strike
   historical options data (R3).

## 4. Critical downstream blockers (S2/S3)

1. **Risk-free-rate ingestion** — zero implementation path exists anywhere in the
   repository; blocks S2 pricing, IV, and Greeks at every computation, the single most
   severe blocker found (R1).
2. **Historical microstructure (depth/bid-ask/trade-level) data** — structurally
   unrecoverable for any date before continuous live-forward archival begins; blocks
   OBI/TFI and most 5-minute-horizon S3 features permanently for historical dates (R2).
3. **Exact-strike expired-options historical data** — blocked by the scrip-master
   archival gap (R3), independent of Dhan's activation status.
4. India VIX is live-ingested but not durably persisted, leaving S2's regime-detection
   capability without a historical record to validate/backtest against (R20).

## 5. Recommended target architecture (summary)

Retain the current modular-monolith structure and the live/historical pipeline
separation unchanged. Fix 8 concrete defects (rate-limiter divide-by-zero, holiday/
expiry-day correctness, canonical-identity `asOf` wiring, silent no-ops, missing
DLQ/quality rules, Iceberg compaction, TimescaleDB compression scheduling, and two
`BLOCKED` follow-up reads). Extend with 5 new capabilities scoped by priority
(instrument/contract master archival, reference-data ingestion, coverage ledger,
dataset manifests, two new quality rules). Defer 4 items explicitly (live tick/depth
archival pending approval, provider failover, Dhan reactivation, Bronze/Silver
tiering) pending policy decisions or prerequisite work. No new microservice is
recommended. Full detail: `PROPOSED_SERVICE_1_TARGET_ARCHITECTURE.md`.

---

## 6. Phase 3 readiness verdict

### 6.1 Is the current Service 1 architecture suitable for Phase 3?

**Yes, conditionally.** The architecture itself (module boundaries, pipeline
separation, canonical-identity schema design) is sound and does not require
restructuring. However, several concrete defects (notably R4's divide-by-zero crash
risk and R14's pricing-correctness gap) should not be carried silently into Phase 3
implementation work without being explicitly scoped as preconditions.

### 6.2 What must be fixed before implementation?

The 8 items in `PROPOSED_SERVICE_1_TARGET_ARCHITECTURE.md` §3 — summarized: Dhan
rate-limiter zero-guard, holiday calendar + expiry-day correctness, canonical-identity
`asOf` wiring, silent no-op remediation (publishSystemEvent, Slack), DLQ/quality-rule
extensions, Iceberg compaction + TimescaleDB compression scheduling, and resolution of
the two `BLOCKED` follow-up questions (Kite canonical-mapping coverage, duplicate
flush-scheduler risk).

### 6.3 Which Phase 2 decisions remain unresolved?

All Phase 2 decisions (D1–D10) remain in their originally decided state; none were
reopened by this audit. The one genuine divergence found — India VIX is live-ingested
today (R20), contrary to Phase 2's "unconfirmed" characterization — sharpens rather
than reverses a Phase 2 conclusion, and is newly captured in this audit's risk
register.

### 6.4 Which credential-backed tests remain blocked?

Unchanged from Phase 2: all five credential-dependent Dhan live-API validations remain
`BLOCKED — DHAN CREDENTIALS NOT PROVIDED`. No new credential-dependent test was
identified or attempted in this audit (the audit rules explicitly prohibited live API
calls).

### 6.5 What is the smallest safe Phase 3 implementation scope?

The 8 fix items (§6.2) plus the two highest-priority, lowest-complexity new
capabilities: (a) India-VIX persistence + inclusion in the default backfill universe
(quick win, data already flows live), and (b) the two missing quality rules
(crossed-book, negative-OI). This scope touches no provider-activation policy, no new
infrastructure capacity, and no cross-service contract — making it the safest
possible Phase 3 starting point.

### 6.6 What should explicitly NOT be included in Phase 3?

- Reactivating Dhan historical ingestion (remains an operator policy decision, Phase 2
  D1) — not an engineering readiness question this audit can resolve.
- Live tick/depth archival (Capability D) — requires explicit human/architecture-board
  approval given its infrastructure cost, per Phase 2 Decision D7.
- Provider failover/multi-provider reconciliation — no validated requirement exists.
- Bronze/Silver dataset tiering — should follow, not precede, the dataset-manifest
  contract design.
- Enabling the Rust sidecar in production — no performance baseline/bottleneck
  justifies it today, and its topic-separation issue (R18) is unresolved.
- Any NSE/BSE direct exchange integration — explicitly out of Service 1's current
  scope per the governing prompt.

### 6.7 What dependencies or approvals are needed?

- An external risk-free-rate data source must be selected (vendor/licensing research,
  out of this audit's scope) before Capability F's rate-ingestion component can be
  scoped.
- Explicit architecture-board sign-off is needed before any live tick/depth archival
  work (Capability D) proceeds, given its capacity and cost profile.
- The two `BLOCKED` follow-up reads (R7, R17) should be resolved with a narrow,
  low-cost investigation before Phase 3 work that depends on their outcome begins.

### 6.8 What are the measurable acceptance criteria?

- Dhan rate-limiter zero-guard: application starts successfully with
  `max-requests-per-second=0` and `historical-selection=dhan` (no crash), verified by
  an automated test.
- Holiday calendar: cross-checked against NSE's published trading-holiday list for the
  current year with zero discrepancies; expiry-day resolver produces the correct day
  per NSE's effective circular for both pre- and post-June-2025 dates in test fixtures.
- Canonical-identity `asOf` wiring: a unit test demonstrating `resolveCanonicalId`
  correctly resolves a historical mapping using `findMappingHistory` for a candle
  bucket time preceding a mapping change.
- Silent no-ops: either a passing integration test demonstrating `publishSystemEvent`
  reaches its declared Kafka topic and Slack alerting performs a real HTTP call, OR
  (if intentionally deferred) the misleading configuration/logging is removed so no
  false signal is produced.
- DLQ/quality rules: unit tests demonstrating a duplicate tick produces a DLQ record,
  a crossed bid/ask book is rejected, and a negative OI value is rejected.
- Iceberg/TimescaleDB: a scheduled compaction job run reduces small-file count in a
  test/staging Iceberg table; `add_compression_policy` is present in a new migration
  and verified via `timescaledb_information.compression_settings`.
- VIX persistence: India VIX candles appear in the historical candle table for a test
  date range without requiring a manual backfill trigger.

---

## 7. Final verdict

# **READY_WITH_PRECONDITIONS**

Service 1's architecture is fundamentally sound and does not require a redesign to
support Phase 3. However, Phase 3 implementation should not begin until the 8
concrete fixes in §6.2 are scoped (not necessarily all completed first, but
explicitly planned as part of Phase 3's own backlog rather than silently
carried forward as latent risk), and until the two `BLOCKED` follow-up reads (R7,
R17) are resolved. The smallest safe Phase 3 scope (§6.5) can begin immediately
without any external dependency or policy decision.

This audit stops here. Per the governing prompt's explicit closing instruction, no
Phase 3 implementation work will begin without explicit human approval of this
closure report and its constituent deliverables (A–M).
