# Future Capability Recommendations — Service 1

**Status:** Synthesis document, written directly. Evaluates architectural need,
feasibility, and priority of 11 future capabilities (A–K) **without implementing any of
them**. No source code was modified. Not all capabilities below are approved by this
document — each is evaluated on its own merits, including recommending deferral where
appropriate.

**Date:** 2026-11-21

---

## A. Historical ingestion job engine

**Why needed:** Already exists in substantial, mature form — this is a re-assessment,
not a greenfield proposal.
**What exists already:** `historical_backfill_jobs`/`historical_chunk_executions`
(self-contained checkpointing, confirmed independent of the live-ingestion
`recovery.checkpoint` package per `HISTORICAL_PIPELINE_DEEP_DIVE.md` §2.9), chunked
(60-day) requests, auto-resuming, cancellable jobs — described as "well-engineered,
persistent-checkpoint-based, auto-resuming, and cancellable — a mature subsystem, not a
prototype."
**What is missing:** Candle correction has no historical-side equivalent (only
re-backfill/upsert); the empty, zero-reference `HistoricalFetchRequest` stub class
should eventually be removed (cosmetic).
**Dependencies/Risks:** None blocking.
**Implementation complexity:** N/A — already implemented.
**Priority:** Not a Phase 3 candidate; this capability is DONE. Only minor cleanup items
apply.
**Phase:** N/A.

## B. Persistent point-in-time instrument and contract master archival

**Why needed:** Directly solves R3 (expired-contract identity becoming permanently
unresolvable) — the single structural blocker preventing exact-strike expired-options
history from ever being obtainable, even if Dhan/Kite API restrictions were lifted.
**Which downstream requirement it solves:** Exact-contract historical options data for
S2/S3 (currently `NOT_SUPPORTED`).
**What exists already:** A live-only scrip-master sync (`DhanInstrumentMappingSyncService`)
that overwrites/discards expired rows; the V11 canonical model's
`provider_instrument_mappings` table already has temporal-validity columns but they are
not being used to retain a permanent history of every provider ID ever seen.
**What is missing:** A dedicated archival table/process that snapshots the scrip master
BEFORE contracts drop off it (e.g., daily snapshot, or event-driven capture of every
newly-observed provider instrument ID with its full attribute set at first-sight time).
**Dependencies:** None technical; requires a new table/migration and a new scheduled job.
**Risks:** Low — purely additive, does not touch existing live paths.
**Implementation complexity:** Medium (new schema + new scheduled sync job + backfill of
already-known currently-active contracts going forward).
**Priority:** HIGH — this is the only way to ever make exact-contract historical options
data obtainable, even prospectively.
**Phase:** Candidate for Phase 3, but only as a **forward-looking** capability — it
cannot recover contracts that have already expired without this archive. Scope
explicitly as "capture from this point forward," not "reconstruct the past."

## C. Kite pre-expiry instrument-token caching

**Why needed:** Kite's own documentation states expired `instrument_token`s are
retrievable only if cached before expiry; this repo does no such caching today
(`EXACT_CONTRACT_OPTIONS_FEASIBILITY.md`, Phase 2).
**Which downstream requirement it solves:** Same as Capability B — exact-contract
historical options history, for the Kite provider specifically.
**What exists already:** Nothing — zero caching mechanism found.
**What is missing:** A scheduled job that captures and durably stores the full
instrument-token mapping for every option/futures contract before its expiry date.
**Dependencies:** Naturally pairs with Capability B (shared archival infrastructure,
different provider source).
**Risks:** Low.
**Implementation complexity:** Low-Medium (Kite already provides an instrument-master
dump endpoint; this is a scheduled snapshot job, not new provider integration).
**Priority:** HIGH — same rationale as B, and lower implementation cost since Kite's
instrument master is already consumed elsewhere in the pipeline.
**Phase:** Candidate for Phase 3, bundled with B as a single "Instrument Master Archival"
initiative spanning both providers.

## D. Live tick and available-depth archival

**Why needed:** The only concretely actionable way to ever close R2 (historical
microstructure is a permanent, unrecoverable gap for past dates) — confirmed across
Phase 2 (Deliverables D/I/J) and this audit (`S2_S3_DATA_READINESS_MATRIX.md`).
**Which downstream requirement it solves:** OBI, TFI, and 4 of 5 of the 5-minute ML
horizon's S3 features; also benefits S2's microstructure-sensitive signals.
**What exists already:** The `flink-datalake\` pipeline archives historical-backfill
**candle** output only; there is no live-tick-side publisher and no tick/depth-shaped
Iceberg schema (confirmed, `PHASE_2_ARCHITECTURE_COMPATIBILITY_REPORT.md`, re-confirmed
this audit).
**What is missing:** (1) A new Iceberg table/Parquet schema distinct from the existing
candle schema; (2) a live-tick-side publisher analogous to
`HistoricalArchiveEventPublisher`, fire-and-forget, with the same "never blocks live
ingestion" guarantee already proven for the backfill path; (3) Kafka/Flink/Garage
capacity resized for a materially higher tick-level (vs. candle-level) throughput
profile that `S1_PHASE_7_DATA_LAKE.md`'s existing sizing was not built for.
**Precondition:** `OrderBookDepth`'s "levels actually supplied" field gap (flagged since
Phase 1) must be closed first if any future provider has variable (non-fixed-5) depth
granularity — not required if the only source remains Kite's fixed 5-level depth.
**Risks:** Medium — new Kafka/storage volume at a materially different scale than
anything currently operated; requires careful capacity planning (per Phase 2's Scenario
C projection, ≈562GB raw / 5 years if run continuously — a projection, not a backfill
estimate).
**Implementation complexity:** HIGH — genuinely new code across three layers (publisher,
schema, capacity).
**Priority:** HIGH in importance (it is the only lever against R2), but HIGH complexity
and requires human/architecture-board approval (per Phase 2 Decision D7) before
scheduling.
**Phase:** Phase 3 candidate ONLY if approved explicitly; otherwise defer to a dedicated
later phase given its complexity and infrastructure cost.

## E. Historical data coverage ledger and gap detection

**Why needed:** No per-instrument/per-day completeness tracking exists today
(confirmed absent, `DATA_ACCURACY_AND_QUALITY_AUDIT.md` §11); operators/S2/S3 currently
have no way to know, without manual inspection, whether a given instrument/date range's
historical data is complete.
**Which downstream requirement it solves:** Dataset reliability for S3's training-data
generation (walk-forward validation requires knowing exactly which historical windows
are trustworthy).
**What exists already:** Per-job completion status (`historical_backfill_jobs`); no
cross-job, continuous coverage view.
**What is missing:** A ledger table (instrument × date × interval → completeness state)
and a scheduled/on-demand gap-detection job that reconciles expected trading days
(via the existing `calendar` package) against actually-persisted candle rows.
**Dependencies:** Reuses existing `calendar` trading-day logic (once R14's holiday-table
completeness gap is also fixed — otherwise the ledger would inherit the same holiday
inaccuracy).
**Risks:** Low — purely additive, read-heavy reconciliation logic.
**Implementation complexity:** Medium.
**Priority:** MEDIUM-HIGH — directly supports S3's reproducibility/versioning
requirements and is low-risk to build.
**Phase:** Good Phase 3 candidate; moderate scope, no provider dependency, closes a real
gap.

## F. Reference-data ingestion, including risk-free rates

**Why needed:** Solves R1, the single highest-priority CRITICAL gap in the entire
register — blocks S2 pricing/Greeks at every horizon.
**Which downstream requirement it solves:** Option pricing, IV computation, Greeks
(all S2 capabilities).
**What exists already:** Nothing — zero risk-free-rate ingestion path; also no
dividend/corporate-action data, no India-VIX historical persistence (R20).
**What is missing:** A new reference-data ingestion module: RBI/FBIL/T-bill rate feed
(external source, licensing/availability to be confirmed — `BLOCKED` pending vendor
research, not assumed available), a `risk_free_rate_reference` table (already proposed,
`RECOMMENDED`, in Phase 1 `HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` §2.3, never applied),
and — as a much lower-cost quick win — wiring the already-live India VIX signal (R20)
into durable storage and the default historical backfill universe.
**Dependencies:** External data source selection (new, not yet investigated in any
phase) for the risk-free rate specifically.
**Risks:** Low for VIX persistence (quick win); Medium for risk-free-rate sourcing
(new external dependency, licensing/reliability unknown).
**Implementation complexity:** Low (VIX persistence) to Medium (risk-free-rate feed,
once a source is selected).
**Priority:** CRITICAL for the risk-free-rate component — this is the platform's single
most important unresolved S2 blocker. HIGH for the VIX quick win (low cost, meaningful
value).
**Phase:** The VIX persistence quick win is an excellent, low-risk Phase 3 candidate.
The risk-free-rate feed requires an external-source decision first (out of this audit's
scope) before implementation can be scoped.

## G. Historical data quality and reconciliation

**Why needed:** No cross-provider conflict reconciliation and no historical-vs-live
upsert precedence verification exists beyond what's already implemented (confirmed:
live-vs-historical upsert precedence genuinely exists and was re-verified, per
`DATA_ACCURACY_AND_QUALITY_AUDIT.md` §8-§9).
**What exists already:** Per-record provenance (`source_provider`/`data_source` column,
confirmed present, §10); live-vs-historical precedence logic; existing quality rules
(price bounds, spread, monotonic volume, timestamp freshness, OI sanity).
**What is missing:** Cross-provider reconciliation is moot today (only one historical
provider active at a time by design) but would become necessary if Capability on
multi-provider failover (K) is ever pursued; also missing: genuine crossed-book check
(R13), explicit negative-OI rejection (R13), completeness scoring (overlaps with
Capability E).
**Dependencies:** Low priority unless multi-provider concurrency (Capability J) is
pursued.
**Risks:** Low.
**Implementation complexity:** Low (the two missing quality rules, R13) to Medium
(full cross-provider reconciliation, only relevant with Capability J).
**Priority:** MEDIUM — the two concrete missing quality rules (crossed-book, negative
OI) are low-cost, high-value Phase 3 candidates; full cross-provider reconciliation
should be deferred until/unless a second provider is actually activated concurrently.
**Phase:** Quality-rule additions: good Phase 3 candidate. Cross-provider
reconciliation: defer to a later phase, contingent on Capability J.

## H. Versioned Bronze/Silver datasets

**Why needed:** Supports S3's explicit requirement for dataset versioning and
reproducibility (stated in the original project specification).
**What exists already:** Nothing resembling a Bronze/Silver/Gold medallion pattern was
found in this repo — the existing `flink-datalake\` Iceberg tables are a single-tier
candle archive, not a multi-tier versioned dataset architecture.
**What is missing:** A defined Bronze (raw, as-ingested) vs. Silver (cleaned,
canonical-identity-resolved, quality-validated) tiering convention, with Iceberg
snapshot/version semantics exposed to S3 for reproducible dataset pinning.
**Dependencies:** Builds on the existing (already-functional) Iceberg infrastructure;
does not require new storage technology, but does require new partitioning/naming
conventions and governance.
**Risks:** Medium — a genuine architectural change to how historical data is organized,
not purely additive; must not disrupt the existing single-tier consumers if any exist.
**Implementation complexity:** Medium-High (conceptual/organizational work plus
moderate implementation).
**Priority:** MEDIUM — valuable for S3 but not blocking any S2 capability; the existing
Iceberg infrastructure's small-file/compaction gap (R10) should be fixed first, since a
multi-tier architecture would compound that risk if built on top of an already-fragile
compaction story.
**Phase:** Defer to a later phase, after R10 (Iceberg compaction) is addressed and after
Capability I (dataset manifests) establishes the contract S3 actually needs — building
Bronze/Silver tiering before the manifest contract is defined risks premature structure.

## I. Historical dataset manifests and downstream publishing

**Why needed:** S2/S3 dataset contract was proposed in Phase 1
(`HISTORICAL_S2_S3_DATASET_CONTRACT.md`) but confirmed **nothing is implemented** —
pure proposal status, unchanged by this audit.
**What exists already:** Nothing beyond the Phase 1 proposal document itself.
**What is missing:** The entire manifest/dataset-ready-event/job-completed-event
mechanism described in Phase 1's proposal — dataset ID/version, job ID, provenance
lineage, completeness status, schema version, idempotency, replay semantics.
**Dependencies:** Should be scoped BEFORE Capability H (Bronze/Silver tiering) — the
manifest contract defines what S3 actually needs to consume, which should drive the
tiering design, not the reverse.
**Risks:** Low-Medium — new Kafka event types and a new manifest table, additive to
existing infrastructure.
**Implementation complexity:** Medium.
**Priority:** MEDIUM-HIGH — this is the actual integration contract between S1 and
S3's dataset needs; without it, S3 has no reliable way to know when a historical dataset
is ready/complete/versioned, regardless of how well S1's internal pipeline works.
**Phase:** Good Phase 3 candidate for its DESIGN (schema, event types); full
implementation may span into a later phase depending on scope negotiated with S3's
actual team/owner (not assessable from this repo alone, since S3 lives in a separate
service).

## J. Provider failover and multi-provider reconciliation

**Why needed:** Theoretical resilience improvement (if Kite becomes unavailable, Dhan
could serve as a failover historical source) — but not currently needed given Dhan is
deactivated by explicit operator policy, and no evidence of a reliability problem with
Kite was found in this audit.
**What exists already:** Both Kite and Dhan historical adapters exist independently;
no failover orchestration, no reconciliation logic between them if both were active
simultaneously (confirmed: `com.marketdata.historical.*` has no such mechanism — this
has never needed to exist since only one historical provider is selected at a time).
**What is missing:** Entire failover/reconciliation layer — provider-health-based
automatic switching, duplicate-resolution rules for overlapping data from two
simultaneously active providers.
**Dependencies:** Requires first reversing the Dhan operator-mandate deactivation
(Phase 2 Decision D1) — an explicit policy decision, not an engineering one.
**Risks:** HIGH if built without that policy reversal being resolved first — building
reconciliation logic for a provider that may never be activated is speculative work.
**Implementation complexity:** HIGH.
**Priority:** LOW — no concrete need identified; purely speculative resilience
improvement without a validated requirement.
**Phase:** Defer indefinitely unless/until the Dhan activation policy changes AND a
specific failover requirement is articulated by the platform owner.

## K. Performance isolation between live and bulk historical workloads

**Why needed:** Verify whether the stated goal ("isolation between live and historical
workloads," per the master project objective) is actually achieved today.
**What exists already (confirmed isolated):** Per `STORAGE_KAFKA_FLINK_ICEBERG_AUDIT.md`
§7.1 — separate producer factories for live vs. historical-archive Kafka publishing;
separate backfill-specific rate limiting and concurrency control
(`BackfillTaskCoordinator`, fixed pool of 2) distinct from live-tick processing.
**What is NOT isolated (confirmed shared):** Per §7.2 — the same TimescaleDB connection
pool (HikariCP) serves both live-tick writes and historical-backfill writes; the same
Kafka cluster/broker resources are shared (expected and acceptable at current scale,
but worth noting as a scaling consideration).
**Dependencies:** None blocking; this is a tuning/capacity question, not a missing
component.
**Risks:** Low at current/near-term scale; becomes a real risk only if historical
backfill volume grows to a point where it contends meaningfully with live-tick write
latency on the shared connection pool.
**Implementation complexity:** Low (a dedicated secondary HikariCP pool for
historical-backfill writes, if ever needed) — not currently necessary.
**Priority:** LOW today — flagged for future monitoring, not immediate action. Revisit
if/when actual backfill volumes approach the HIGH-scale scenario modeled in Phase 1's
`HISTORICAL_PERFORMANCE_AND_SCALE_MODEL.md`.
**Phase:** Not a Phase 3 candidate; a monitoring/revisit item for a later phase,
contingent on observed (not estimated) contention.

---

## Priority summary (not all approved — see individual verdicts)

| Capability | Priority | Phase 3 candidate? |
|---|---|---|
| A — Historical job engine | N/A (done) | No — already complete |
| B — Instrument master archival (Dhan) | HIGH | Yes, forward-looking scope only |
| C — Kite pre-expiry token caching | HIGH | Yes, bundled with B |
| D — Live tick/depth archival | HIGH (importance) / HIGH (complexity) | Only if explicitly approved (Decision D7) |
| E — Coverage ledger / gap detection | MEDIUM-HIGH | Yes |
| F — Reference data (risk-free rate + VIX) | CRITICAL (rate) / HIGH (VIX quick win) | VIX: yes. Rate: pending source selection |
| G — Quality/reconciliation | MEDIUM (2 rules) / LOW (cross-provider) | Quality rules: yes. Cross-provider: defer |
| H — Bronze/Silver datasets | MEDIUM | Defer until after I and R10 |
| I — Dataset manifests | MEDIUM-HIGH | Yes, design phase |
| J — Provider failover | LOW | Defer indefinitely |
| K — Workload isolation | LOW | Defer, monitor only |

No capability above is auto-approved by virtue of appearing in this list — each
requires its own scoping and, where noted, explicit human/architecture-board approval
before Phase 3 implementation begins.
