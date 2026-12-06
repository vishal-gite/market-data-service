# Archive — Historical Phase Documentation

This directory preserves historical phase-specific audit, planning, and
decision documents produced during the project's earlier execution phases.
**These are historical context only — none reflect current status.** For
current, maintained documentation, see the numbered `docs/01-*` through
`docs/13-*` directories one level up.

93 files are preserved here, organized as follows:

| Subdirectory / location | Original content |
|---|---|
| `docs/archive/*.md` (flat, 43 files) | Historical/Phase-era root-level reports: architecture audits, Dhan/historical-data feasibility and coverage reports, Phase 1/2 closure reports, `S1_PHASE_0` through `S1_PHASE_7` narrative reports, `S1_FINAL_*` reports, provider capability matrices, Rust data-plane feasibility notes |
| `service-1-audit/` | Repository inventory, actual-architecture reconstruction, domain/contract-identity audits, live/historical pipeline deep dives, data-quality audit, S2/S3 readiness matrix, storage/Kafka/Flink/Iceberg audit, proposed target architecture |
| `service-1-phase4/` | Phase 4 target architecture, data model, risk register, implementation tracker/roadmap/report, decisions required, provider capability matrix, current-state analysis |
| `service-1-phase5/` | Phase 5 target architecture, dataset model, API design, gap analysis (including the corrected version), decision register (D1-D9), execution tracker, acceptance criteria, session evidence summary, and the raw evidence ZIP (`SERVICE1_EVIDENCE_20261205_221901.zip`) |
| `architecture/` | Prior implementation-plan document |

## Why these were archived
This project underwent a documentation restructuring that consolidated ~95
fragmented, phase-specific markdown files (many superseded by later
"_FINAL"/"_CORRECTED" versions of themselves) into a single maintained
knowledge base. The most authoritative facts from these documents —
especially `service-1-phase5/EXECUTION_TRACKER.md`,
`service-1-phase5/GAP_ANALYSIS_CORRECTED.md`, and
`service-1-phase5/SESSION_EVIDENCE_SUMMARY.md` — were extracted and
re-grounded into `docs/01-overview/IMPLEMENTATION_STATUS.md`,
`docs/11-knowledge-base/KNOWN_ISSUES.md`, and the ADRs under
`docs/12-decisions/`.

## Rules for this directory going forward
- Do not edit these files to "update" status — they are frozen historical
  snapshots. Update the current documentation instead.
- Do not delete the evidence ZIP — it is the only raw verification artifact
  from that phase of work.
- If a new major phase of work produces similarly fragmented phase-specific
  reports, the same consolidation process should be repeated rather than
  letting a new fragmented set accumulate indefinitely.
