# Historical Data Platform — Implementation Roadmap (Phase 1 Deliverable F)

**Status of this document:** Phase 1 remediation deliverable. This is a planning
document only — nothing here authorizes or constitutes a source-code change.
Every item cross-references the evidence-based audit in
`docs\HISTORICAL_REPOSITORY_AUDIT.md` (Deliverable A), the Dhan API findings in
`docs\DHAN_HISTORICAL_API_COVERAGE.md` (Deliverable B), the field-level gaps in
`docs\HISTORICAL_DATA_REQUIREMENTS_MATRIX.md` (Deliverable C), the schema gaps in
`docs\HISTORICAL_DATABASE_AND_SCHEMA_DESIGN.md` (Deliverable E), and the identity
decision in `docs\HISTORICAL_ARCHITECTURE_DECISIONS.md` (Deliverable G). Where those
companion documents were produced in parallel with this one, item details here are
necessarily summarized — treat the companion document as authoritative for field-level
detail and this document as authoritative for sequencing/priority only.

Classification labels used below follow the Phase 1 convention: VERIFIED, RECOMMENDED,
CONDITIONAL, UNVERIFIED, BLOCKED, NOT_SUPPORTED.

---

## 1. Baseline — what already exists (VERIFIED, source: docs\S1_PHASE_6_HISTORICAL_INGESTION.md, docs\S1_PHASE_7_DATA_LAKE.md)

- Historical REST ingestion (Kite + Dhan), chunked backfill, resume-from-checkpoint,
  job cancellation, calendar-aware gap detection, and reconciliation reporting are
  **IMPLEMENTED AND VERIFIED** (34 passing tests in the `historical` package, 316
  passing in the full suite at time of that phase's report).
- The Flink → Parquet → Iceberg → Garage data-lake archival pipeline is reported
  **COMPLETE** in `docs\S1_PHASE_7_DATA_LAKE.md`, verified against a real Flink
  cluster, a real Postgres-backed Iceberg `JdbcCatalog`, and a real Garage
  S3-compatible store, decoupled from live ingestion via Kafka
  (`marketdata.historical.archive` + `.dlq`).
- Canonical, provider-agnostic instrument identity (`canonical_instruments` +
  versioned `provider_instrument_mappings`, `V11__canonical_instrument_mapping.sql`)
  is **IMPLEMENTED AND VERIFIED** — see Deliverable G for whether it is fully wired
  into the historical hot path.

This roadmap therefore does **not** propose re-building any of the above. It only
addresses gaps identified during this Phase 1 remediation.

---

## 2. Roadmap structure

Each item states: Gap source, Priority, Dependency, Classification of the gap itself,
and Acceptance criterion for calling it closed. Priority is P0 (blocks correctness or
safety), P1 (blocks a stated platform objective), P2 (improvement/hardening).

### P0 — Correctness and identity gaps

| # | Item | Gap source | Classification | Dependency | Acceptance criterion |
|---|---|---|---|---|---|
| F1 | Resolve whether Kafka partition key / hot-path `NormalizedTick` uses canonical instrument id vs raw provider token, per the recorded `p0-kafka-canonical-key` deferred decision | Deliverable G | CONDITIONAL — depends on Deliverable G's finding | None | Deliverable G's decision section is implemented exactly as documented, or an explicit new ADR is written if the recommendation changes |
| F2 | Close `S1_DATA_DICTIONARY.md`'s documented gap: no `canonicalInstrumentId` field on `NormalizedTick`/`CandleBar` | Deliverable A, S1_DATA_DICTIONARY.md | VERIFIED gap (documented) | F1 | Field added with migration/compat plan reviewed, not merely proposed |
| F3 | Address `OrderBookDepth` always materializing 5 levels (cannot express "0 or partial levels supplied") before onboarding any provider with different depth granularity (e.g., Dhan's 20/200-level depth) | S1_DATA_DICTIONARY.md | VERIFIED gap | None | `OrderBookDepth` carries an explicit "levels actually supplied" count |

### P1 — Historical data coverage gaps (per Deliverable B/C)

| # | Item | Gap source | Classification | Dependency | Acceptance criterion |
|---|---|---|---|---|---|
| F4 | Decide Dhan Rolling Options API (`POST /v2/charts/rollingoption`) adoption based on actual documented capability (expired-contract rolling history vs full chain snapshots vs microstructure) | Deliverable B | Depends on Deliverable B's six-label findings | Deliverable B | Explicit go/no-go decision recorded with rationale; do not adopt silently |
| F5 | Add schema support for fields identified as missing against the PDF requirements matrix (bid/ask history, OI time series granularity, futures basis, India VIX history, risk-free rate reference, dividend/corporate-action reference, exchange calendar table) | Deliverable C, E | RECOMMENDED (proposed) | None | Each proposed table in Deliverable E reviewed and either accepted (migration drafted, not yet applied) or explicitly deferred with reason |
| F6 | Confirm whether `HistoricalFetchRequest` dead-code stub (zero call sites, flagged in `S1_PHASE_6_HISTORICAL_INGESTION.md`) should be deleted | S1_PHASE_6_HISTORICAL_INGESTION.md | VERIFIED (dead code) | None | Deletion ticket filed; not performed under Phase 1 (source-change prohibition) |

### P1 — S2/S3 integration

| # | Item | Gap source | Classification | Dependency | Acceptance criterion |
|---|---|---|---|---|---|
| F7 | Implement the dataset-ready / job-completed / job-failed historical event contract | Deliverable H | RECOMMENDED (proposed contract, not yet implemented — verify against source first) | F5 | Contract reviewed and approved by S2/S3 owning teams before implementation begins |
| F8 | Keep historical dataset events on a dedicated topic, never shared with live market-data topics | Deliverable H | RECOMMENDED | F7 | Topic naming finalized, documented in Kafka topic inventory |

### P2 — Operational hardening

| # | Item | Gap source | Classification | Dependency | Acceptance criterion |
|---|---|---|---|---|---|
| F9 | Live, credential-backed acceptance test of Kite/Dhan historical backfill (currently BLOCKED — no sandbox credentials in this environment) | S1_PHASE_6_HISTORICAL_INGESTION.md | BLOCKED BY EXTERNAL DEPENDENCY | Credentials | A real backfill run executed and reconciled against provider-reported counts |
| F10 | Validate performance/scale assumptions in Deliverable I against a real load test once a non-production environment with provider access exists | Deliverable I | UNVERIFIED (theoretical only today) | F9 | At least one scenario's estimated duration compared against measured duration, variance documented |
| F11 | Delete or formally deprecate superseded documentation files identified in Deliverable J | Deliverable J | RECOMMENDED | None | "SUPERSEDED" banners added (separate, explicitly authorized task — documentation only) |

---

## 3. Sequencing rationale

1. **Identity (F1–F3) is sequenced first** because every downstream historical field
   (Deliverable C), schema proposal (Deliverable E), and S2/S3 contract (Deliverable H)
   assumes a specific instrument-identity shape. Changing it later would require
   re-keying already-delivered datasets.
2. **Coverage gaps (F4–F6)** are sequenced next because they determine whether new
   provider integrations (Dhan rolling options) or schema columns are needed before
   the S2/S3 contract can be finalized with real field names.
3. **S2/S3 integration (F7–F8)** depends on both of the above being settled, since the
   dataset manifest (Deliverable H) must reference final field/identity names.
4. **Operational hardening (F9–F11)** is explicitly gated on external dependencies
   (live credentials) that are outside this engagement's control and are correctly
   classified BLOCKED rather than silently skipped.

## 4. Explicit non-goals of this roadmap

- It does not authorize any schema migration, Kafka topic creation, or code change —
  all "acceptance criteria" above describe future, separately-approved work.
- It does not re-litigate the Phase 6/Phase 7 implementation, both independently
  verified as complete for their stated scope.
- It does not estimate calendar dates/effort — Phase 1's mandate is architecture and
  requirements closure, not scheduling commitments.

## 5. Open items requiring explicit user/stakeholder decision before Phase 2

- Whether to pursue F1 (canonical id in hot path / Kafka key) now or continue
  deferring it, given it was a deliberate, documented trade-off in a prior session.
- Whether Dhan Rolling Options API (F4) is adopted at all, pending Deliverable B's
  findings and the existing operator policy ("DhanHQ must not be activated per
  mandate," per `docs\S1_PROVIDER_CAPABILITY_MATRIX.md`) — these two constraints may
  be in tension and must be reconciled by the platform owner, not assumed here.
- Which of the Deliverable E schema proposals (F5) are in scope for near-term
  implementation vs deferred.
