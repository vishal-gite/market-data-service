# DOCUMENTATION_MAINTENANCE.md

How to keep this documentation set accurate as the codebase evolves.

## Source-of-truth precedence
1. Actual production source code and configuration.
2. Actual executed migrations and real database schema.
3. Verified runtime/test evidence (logs, test results, evidence archives).
4. This `docs/` knowledge base.
5. `docs/archive/` historical phase reports (context only — never treat as
   current status).

If a conflict is found between this knowledge base and the actual code,
**the code wins**; fix the documentation, and log the discrepancy in
[`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
if it reveals an actual defect rather than just a stale doc.

## When to update documentation
- Any change to Kafka topics/schemas → update
  `docs/06-api-contracts/KAFKA_TOPICS_REFERENCE.md`.
- Any change to REST endpoints → update
  `docs/06-api-contracts/REST_API_REFERENCE.md`.
- Any schema migration → update `docs/05-data-platform/MIGRATION_HISTORY.md`
  and `DATA_DICTIONARY.md`.
- Any change to implementation/verification status → update
  `docs/01-overview/IMPLEMENTATION_STATUS.md` and
  `REQUIREMENTS_TRACEABILITY.md`.
- Any new architectural decision or boundary change → add a new ADR under
  `docs/12-decisions/` (never edit a published ADR's decision after the
  fact — add a new ADR that supersedes it instead).
- Any newly discovered defect/gap → add to
  `docs/11-knowledge-base/KNOWN_ISSUES.md` with a stable `KI-NN` ID.
- Any closed known issue → mark it resolved in place (keep the ID; do not
  delete, to preserve historical traceability) and cross-reference the fix.
- Any package/module restructuring → update
  `docs/07-implementation/PACKAGE_REFERENCE.md` and
  `docs/13-ai-enablement/CODEBASE_NAVIGATION.md`.

## Style and accuracy rules
- State claims only when grounded in actual inspected code, config, or
  evidence — never invent file paths, class names, or statistics.
- Clearly distinguish "implemented," "code-level verified," and "runtime
  verified." Never upgrade a status without the evidence to back it.
- Every Mermaid diagram must be re-checked for valid syntax after editing.
- Internal Markdown links must use relative paths and must resolve.
- Keep documents scoped to their numbered folder's purpose; cross-link
  rather than duplicate content across folders.

## Periodic validation
Before considering a documentation update complete:
1. Confirm every referenced file/class/config property/endpoint/topic
   actually exists (`grep`/`glob` against source).
2. Confirm internal links resolve.
3. Confirm no contradictory claims exist across documents (e.g., a status
   marked "runtime verified" in one file and "not started" in another).
4. Run `git status`/`git diff` to confirm only intended files changed.
