# CRITICAL_INVARIANTS.md

Non-negotiable correctness rules. Any change that violates one of these must
be rejected or explicitly escalated for approval — never silently relaxed to
make a feature "work."

1. **Never fabricate market data.** Missing candles/ticks must be classified
   as missing, never synthesized or interpolated silently.
2. **Never silently replace missing values with misleading defaults.** A
   null/absent value must stay visibly absent, not become `0` or a copied
   prior value without explicit, documented classification logic (e.g. the
   derivation engine's explicit missing/partial-bucket classification).
3. **Never confuse provider tokens with canonical instrument identity.**
   Always resolve through the point-in-time mapping layer; never key
   business logic directly off a raw broker token.
4. **Preserve point-in-time instrument mapping.** Resolve identity "as of" the
   relevant data's own timestamp, not "as of now," for any historical
   reprocessing.
5. **Preserve provider provenance.** Persisted/published/archived records
   must carry which provider actually supplied the data — never assume a
   single hardcoded provider in shared code paths (this was rem-4.2's fix;
   do not regress it).
6. **Preserve price and timestamp precision.** Do not round/truncate beyond
   what the source data and documented column types support.
7. **Preserve volume and OI semantics.** Do not conflate traded volume with
   open interest, or apply equity-style semantics to derivatives-only fields.
8. **Never silently lose committed corrections.** Any correction path must
   have a durable, recoverable publication mechanism (the outbox pattern,
   ADR-004) — never a fire-and-forget best-effort publish as the only path.
9. **Never create misleading dataset completion states.** A partially
   available dataset/coverage must be classified as partial/incomplete, not
   silently reported as complete.
10. **Preserve immutable revision semantics.** A published dataset revision's
    content must never change after publication (ADR-006); a genuine content
    change must produce a new revision.
11. **Never silently substitute an incorrect snapshot.** A historical query
    for a specific revision must return that revision's pinned snapshot data
    — never silently fall back to latest-HEAD. If a pin cannot be honored,
    fail loudly, don't substitute.
12. **Preserve downstream contract compatibility.** Changing a Kafka
    event/REST response schema is a breaking-change risk for S2/S3 — see
    [`CHANGE_IMPACT_GUIDE.md`](CHANGE_IMPACT_GUIDE.md) before changing any
    published contract.
13. **Never expose credentials.** No real tokens/secrets/credentials in code,
    config committed to source control, logs, or documentation.
14. **Never activate disabled providers without authorization.** The active
    live broker (`LiveMarketDataProvider`) is a deliberate policy choice
    (ADR-001) — do not flip it, or activate a dormant provider, as a side
    effect of an unrelated change.
15. **Never introduce forecasting, pricing, Greeks, or feature-engineering
    logic into Service 1** (ADR-008) — that is S2/S3's domain.
16. **Do not treat Iceberg snapshot IDs as chronological sequence numbers**
    (see [`../11-knowledge-base/KNOWN_ISSUES.md`](../11-knowledge-base/KNOWN_ISSUES.md)
    KI-09) — this is a known fragile assumption in existing code; do not
    introduce new code that relies on it without first validating via
    timestamp/parent-chain.
17. **Do not mark an empty/zero-data runtime pass as proof of populated-data
    correctness.** These are distinct verification claims — keep them
    labeled distinctly in status tracking (a lesson learned this session).

Discovered additional invariants should be added here, not silently assumed
elsewhere.

18. **Keep one admitted live gateway per shared MBDC database.** The durable
    claim outlives the process. Replacement requires external termination or
    fencing followed by compare-and-delete of the recorded claim. A scheduled
    retry, timeout or stale timestamp cannot grant a second owner.
