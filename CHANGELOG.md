# Changelog

This changelog begins at the point this documentation restructuring was
performed. Prior history is preserved in `docs/archive/` as historical phase
reports rather than retroactively reconstructed here.

## [Unreleased]

### Documentation
- Restructured all Service 1 engineering documentation into a numbered
  `docs/01-overview` through `docs/13-ai-enablement` knowledge base,
  consolidating ~95 previously fragmented phase-specific markdown files.
- Added root AI-agent instruction files: `AGENTS.md`, `CLAUDE.md`,
  `.github/copilot-instructions.md`.
- Added `CONTRIBUTING.md`, `SECURITY.md`, this `CHANGELOG.md`.
- Added 9 Architecture Decision Records under `docs/12-decisions/`.
- Consolidated known issues (33 items), known limitations, technical debt,
  lessons learned, glossary, pending work, and a troubleshooting FAQ under
  `docs/11-knowledge-base/`.
- Moved superseded phase-specific documentation to `docs/archive/` (see that
  directory's `README.md` for the historical index).
- **No source code, test, configuration, or migration files were changed as
  part of this documentation restructuring.**

### Prior engineering work (summarized from `docs/archive/`, not re-dated here)
- Implemented six remediation items: durable transactional correction
  publication (outbox), provider-aware canonical identity, authoritative
  candle selection, hardened Iceberg RowDelta writer, durable stale-partition
  correction deduplication, and migration-safety verification (V13-V24
  applied against real TimescaleDB).
- Implemented the historical data-lake platform: bounded Flink derivation
  job and orchestration, correction reconciliation consumer and Iceberg
  maintenance jobs, research dataset assembly and publication, bounded
  Iceberg query API, asynchronous Parquet export via Garage, and lineage/
  observability instrumentation.
