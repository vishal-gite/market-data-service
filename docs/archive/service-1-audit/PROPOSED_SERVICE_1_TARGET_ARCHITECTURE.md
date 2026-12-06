# Proposed Service 1 Target Architecture

**Status:** Synthesis document, written directly after Deliverables A–K. A
recommendation only — **not implemented**. No source code, configuration, schema, or
dependency was changed to produce this document.

**Date:** 2026-11-21

---

## 1. Guiding principle

Keep the two existing pipelines **logically independent**, exactly as they are today:

1. **Live pipeline** — Kite Connect WebSocket → decode → normalize → canonical identity
   → quality → candle aggregation → Kafka → TimescaleDB.
2. **Historical pipeline** — Dhan (currently deactivated by operator policy) → chunked
   REST fetch → canonical identity → quality → candle persistence → Iceberg archival.

This audit found no evidence that merging these pipelines would reduce complexity or
improve correctness — on the contrary, their separation is intentional and largely
sound (confirmed isolated at the Kafka-producer and rate-limiting layers, per
`STORAGE_KAFKA_FLINK_ICEBERG_AUDIT.md` §7.1). The target architecture below **extends**
this separation rather than collapsing it.

---

## 2. What stays unchanged

- **Service boundary** between S1 (ingestion/normalization/candles), S2 (pricing/
  Greeks/analytics), and S3 (features/datasets) — no evidence found in this audit
  justifies moving any responsibility across these boundaries.
- **Live pipeline topology**: Kite WebSocket → `connectivity` → `ingestion` →
  `normalization` → `instrument.canonical` → `quality` → `candle` → `publishing` →
  `persistence`. This flow is correct and reasonably mature; its gaps (R8, R9) are
  refinements, not redesigns.
- **Historical pipeline topology**: `historical` package's chunked-request,
  checkpointed-job design (`historical_backfill_jobs`/`historical_chunk_executions`) —
  described as "a mature subsystem, not a prototype" — is retained as-is.
  **DECISION: RETAIN.**
- **Canonical identity model (V11)**: the versioned, temporally-valid
  `provider_instrument_mappings` design is structurally sound; its gap is in how it is
  *called* (R5), not in its schema design. **DECISION: RETAIN schema, FIX call sites.**
- **Dhan deactivation**: remains an explicit operator policy decision (Phase 2 Decision
  D1), not reversed by this audit. **DECISION: RETAIN (no change recommended).**
- **Rust sidecar's default-disabled state**: remains disabled; this audit found no
  performance measurement justifying enabling it today (no baseline/bottleneck evidence
  exists per the project's own "do not optimize without measurement" rule).
  **DECISION: RETAIN disabled.**

---

## 3. What needs fixing (pre-Phase-3 preconditions, addressed as direct bug fixes, not architectural change)

These are correctness/operational-integrity fixes that should be resolved before or
early within Phase 3, independent of any new capability work:

1. **R4 — Dhan divide-by-zero crash on `max-requests-per-second=0`**: guard the
   rate-limiter construction against a zero configured value. **DECISION: FIX.**
2. **R14 — Holiday calendar completeness + Thursday/Tuesday expiry assumption**:
   correct `NseHolidayProvider` and `DerivativeExpiryResolver` against NSE's actual
   circular. Directly affects S2 pricing correctness today, independent of any new
   feature. **DECISION: FIX, highest-priority correctness item.**
3. **R5 — `resolveCanonicalId` not honoring `asOf`**: wire the existing
   `findMappingHistory` capability into the one real historical caller
   (`HistoricalArchiveEventPublisher.publishCandle`), passing the candle's own bucket
   time instead of `Instant.now()`. **DECISION: FIX — schema already supports it.**
4. **R16 — Silent no-ops (`publishSystemEvent`, Slack alerting)**: either wire them to
   their declared destinations or remove the false-success logging/config flags so
   operators are not misled. **DECISION: FIX — low complexity, meaningful operational
   value.**
5. **R12/R13 — Missing DLQ record for dropped duplicates; no genuine crossed-book or
   negative-OI check**: extend the existing quarantine/DLQ and quality-rule frameworks,
   which are otherwise sound. **DECISION: EXTEND (not rewrite).**
6. **R10/R11 — No Iceberg compaction job; TimescaleDB compression policy never
   scheduled**: add a scheduled Iceberg maintenance job and a
   `add_compression_policy` call. Both frameworks already exist; this is enabling what
   was designed but not completed. **DECISION: EXTEND.**
7. **R17 — Possible duplicate flush scheduler**: resolve via the targeted follow-up
   read flagged in the risk register before deciding RETAIN vs. DEPRECATE.
8. **R7 — Kite canonical-mapping coverage**: resolve via a targeted follow-up read
   (same BLOCKED item) before any Phase 3 identity-dependent feature work proceeds,
   since this affects the platform's primary live provider.

None of items 1–8 require a new component or a boundary change — they are
bug-fixes/extensions within existing modules, consistent with a REFACTOR/OPTIMIZE
disposition, not REWRITE.

---

## 4. What needs extending (new capabilities, scoped from `FUTURE_CAPABILITY_RECOMMENDATIONS.md`)

Ranked by priority, these extend existing modules rather than introducing new services:

1. **Instrument/contract master archival** (Capabilities B + C combined) — extends the
   existing `instrument.canonical`/mapping-sync infrastructure with a forward-looking
   snapshot mechanism for both Dhan and Kite. New table(s), new scheduled job. Lives
   inside the existing `instrument` package domain — **no new service needed.**
2. **Risk-free-rate + India-VIX reference data** (Capability F) — new
   `reference-data` sub-domain within S1 (or a thin new module), feeding S2. VIX
   persistence is a quick win (data already flows live); risk-free rate requires an
   external source decision first, which is outside this audit's scope to select.
3. **Historical coverage ledger / gap detection** (Capability E) — extends the
   `historical` package with a reconciliation job against the `calendar` package's
   trading-day logic (once holiday-table completeness, item 2 above, is fixed).
4. **Dataset manifests and S1→S3 publishing contract** (Capability I) — new Kafka
   event types + a manifest table, designed in coordination with S3's actual
   requirements (cannot be fully specified from S1's repository alone).
5. **Two missing quality rules** (part of Capability G) — crossed-book and
   negative-OI checks, extending the existing `quality` package's rule catalog.

---

## 5. What is missing entirely (structural gaps, not simply unimplemented features)

- **Historical microstructure (depth/trade-level) for any date before continuous
  live-forward archival begins** (R2) — this is a permanent ceiling, not a backlog
  item. The target architecture explicitly does **not** promise to backfill this; it
  can only begin capturing it going forward if Capability D is approved.
- **A genuine Bronze/Silver/Gold dataset tiering convention** (Capability H) — does not
  exist today in any form; deliberately deferred until the manifest contract
  (Capability I) defines what S3 actually needs, to avoid premature structural
  commitment.

---

## 6. What should be deferred (explicitly, with reasoning)

- **Live tick/depth archival (Capability D)** — HIGH importance but HIGH complexity and
  infrastructure cost (~562GB/5yr raw projection at current estimate); requires
  explicit human/architecture-board approval per Phase 2 Decision D7 before any Phase 3
  scheduling. **DEFER pending approval**, do not implicitly bundle into Phase 3 scope.
- **Provider failover/multi-provider reconciliation (Capability J)** — no validated
  requirement exists; contingent on a future, currently-hypothetical reversal of the
  Dhan deactivation policy. **DEFER indefinitely.**
- **Dhan historical reactivation itself** — remains an operator policy decision
  (Phase 2 D1), not an engineering readiness question; even if reversed, item 1 in §3
  (the divide-by-zero fix) and Capability B/C (scrip-master archival) should land
  first. **DEFER to a separate policy decision**, independent of Phase 3 engineering
  scope.
- **Bronze/Silver dataset tiering (Capability H)** — see §5; sequence after manifest
  design (Capability I) and after Iceberg compaction (item 6 in §3) are both resolved.
- **Workload isolation hardening (Capability K)** — no current contention evidence;
  revisit only if observed (not estimated) backfill-volume growth creates measurable
  contention with live-tick writes on the shared connection pool.

---

## 7. Why each proposed component is necessary and how it interacts with others

```
                    ┌─────────────────────────────────────────────┐
                    │              LIVE PIPELINE (Kite)            │
                    │  connectivity → ingestion → normalization    │
                    │  → instrument.canonical (FIX: asOf wiring,   │
                    │    FIX: Kite coverage verification)          │
                    │  → quality (EXTEND: crossed-book, neg-OI,    │
                    │    dedup DLQ)                                │
                    │  → candle → publishing (FIX: publishSystem-  │
                    │    Event, Slack no-op) → persistence         │
                    │                                               │
                    │  [NEW, forward-only] tick/depth archival     │
                    │  (Capability D — deferred pending approval)  │
                    └───────────────┬───────────────────────────────┘
                                    │ Kafka: normalized-ticks, candles
                                    ▼
                    ┌─────────────────────────────────────────────┐
                    │         HISTORICAL PIPELINE (Dhan,           │
                    │         currently deactivated by policy)     │
                    │  historical (FIX: rate-limiter zero-guard)   │
                    │  → instrument.canonical (shared with live)   │
                    │  → quality (shared with live)                │
                    │  → candle persistence → Iceberg archival     │
                    │    (EXTEND: compaction job)                  │
                    │                                               │
                    │  [NEW] Instrument/contract master archival   │
                    │  (Capabilities B+C) — feeds canonical layer  │
                    │  [NEW] Coverage ledger (Capability E)        │
                    └───────────────┬───────────────────────────────┘
                                    │
                                    ▼
                    ┌─────────────────────────────────────────────┐
                    │  [NEW] Reference data (risk-free rate, VIX   │
                    │  persistence) — Capability F                 │
                    │  [NEW] Dataset manifests — Capability I      │
                    └───────────────┬───────────────────────────────┘
                                    │ Kafka / published datasets
                                    ▼
                         S2 (pricing/Greeks/analytics)
                         S3 (features/datasets/labels)
```

- The **canonical-identity layer is shared** between live and historical pipelines by
  design (it already is, via V11) — this is correct and should not change; only its
  invocation correctness (R5) and Kite coverage (R7) need resolving.
- The **quality layer is shared** between both pipelines today and should remain so —
  extending it with two new rules benefits both pipelines without duplicating logic.
- **Reference data and dataset manifests are new, S1-side additions** that sit
  downstream of both pipelines, consuming their already-published candle events — they
  do not require a new microservice; they fit within S1's existing boundary since they
  produce inputs S2/S3 consume, consistent with "S1 owns market data ingestion,
  normalization, quality, ordering, candles and market-data publishing."
- **No new microservice is recommended.** Every proposed addition (instrument
  archival, reference data, coverage ledger, dataset manifests) is a new **module**
  within S1's existing structure, not a new deployable service. This audit found no
  evidence that S1's current modular monolith structure is a scaling or deployability
  bottleneck — the actual gaps found were logic/wiring gaps (R1–R21), not structural
  ones requiring service decomposition.

---

## 8. Is the current modular architecture sufficient, or does it require changes?

**Sufficient, with targeted extension.** This audit's evidence (Deliverable B) shows
the existing 18-package domain structure already cleanly separates concerns
(`connectivity`, `ingestion`, `normalization`, `instrument`, `quality`, `candle`,
`publishing`, `persistence`, `historical`, `calendar`, `recovery`, `observability`,
`subscription`, `auth`, `common`, `config`, `rustsidecar`). No finding in this audit
suggests splitting any of these further, or merging any of them, is warranted. The
disconnected/stub items found (R16, R17, R19) are implementation defects within
existing packages, not evidence of misplaced package boundaries.

**DECISION for Service 1's overall structure: RETAIN current modular-monolith
architecture; OPTIMIZE/EXTEND specific modules per §3–§4 above.**
