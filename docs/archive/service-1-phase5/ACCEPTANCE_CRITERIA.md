# Acceptance Criteria (Consolidated)

Consolidates per-batch acceptance criteria from `IMPLEMENTATION_ROADMAP_FINAL.md` into a single checklist, split explicitly by verification type. No item here may be marked satisfied by documentation alone — each requires passing code (tests) or, where marked, actual infrastructure evidence.

## Unit / integration test acceptance (no Docker required)

- [ ] `research_datasets`/`research_dataset_revisions`/`research_dataset_constituents` schema migrations apply cleanly against a test database; unique constraints verified by negative tests (duplicate `dataset_key`, duplicate `(dataset_id, revision_number)`, duplicate constituent key all rejected).
- [ ] Concurrent revision-number allocation test: N parallel transactions requesting the next revision for the same dataset never produce duplicate or skipped numbers.
- [ ] No-op-refresh test: re-running derivation with identical source data produces no new revision (content-hash match).
- [ ] Timeframe parity test suite: golden-fixture comparison between `MultiTimeFrameAggregator` (5m/15m) and the new batch derivation job's output for overlapping buckets, across at least: a normal full session, a session with 1m gaps, and a Muhurat/special session.
- [ ] Session-aware bucket boundary test: 1h/1d buckets anchor to 09:15 IST session start, not UTC midnight.
- [ ] Missing-data classification test: buckets with zero source candles are not fabricated; buckets with partial coverage are flagged `is_partial`/appropriate availability status, never silently filled.
- [ ] Correction reconciliation test: simulated correction event results in exactly one equality-delete + append cycle per `(instrument_token, trading_date, timeframe)`; duplicate correction events (same key, redelivered) do not double-process or corrupt state.
- [ ] Idempotent resume test: job crash simulated between equality-delete and append; re-run completes without duplicate or missing rows.
- [ ] Lineage-before-completion test: a simulated failure after Iceberg write but before the lineage transaction commits leaves the job `FAILED`/retryable, never `COMPLETED` without constituent rows.
- [ ] Source manifest dedup test: two overlapping contributing jobs for the same `(instrument, timeframe, date)` produce exactly one constituent row, with the superseded contribution recorded in `superseded_by_job_id`.
- [ ] Outbox/publication reliability test (new topic): mirrors the existing Phase 4.3 test suite — retry on failure, deterministic `eventId` on redelivery, recovery scheduler reclaims stuck `PENDING` rows.
- [ ] API auth enforcement test: all new endpoints reject requests without the valid service token; bounded-query endpoint returns `400` (not partial data) when the requested range/row count exceeds the cap.
- [ ] Partition-pruning assertion test: a bounded Iceberg query against a fixture table with instrument partitioning only scans the expected partition files (not a full table scan).
- [ ] Metrics emission test: Micrometer registries record processing throughput/latency/failure counters and stale-partition backlog gauge after a simulated job run.

## Runtime / infrastructure validation required (blocked on Docker/Flink/Garage availability — NOT satisfied by this analysis)

- [ ] Actual `flink run` submission of the new bounded derivation job against the existing session cluster; confirm no resource contention with the always-on streaming archive job.
- [ ] Real Iceberg `ExpireSnapshots`/`RewriteManifests` execution against a table with accumulated snapshot history; confirm metadata size reduction.
- [ ] Real equality-delete + append correctness and performance at a realistic file/row count.
- [ ] Real bounded-query latency against production-scale Iceberg data (with and without instrument partitioning, to quantify the G7 fix's actual benefit).
- [ ] Real Garage presigned-URL generation and TTL enforcement.
- [ ] Confirmation of whether a metrics dashboard/alerting backend currently consumes Micrometer output (D6) — observability claims in 5.7 cannot be marked operationally complete until this is confirmed.
- [ ] End-to-end Flink MiniCluster or real-cluster checkpoint-recovery test for the new bounded job under simulated TaskManager failure.

## Explicit non-goals (must NOT be claimed as satisfied by Phase 5)

- Early-closure session boundary correctness (D5 — standing gap, not fixed here).
- Exact Muhurat/special-session date accuracy (calendar module limitation, consumed as-is with `session_type = SPECIAL` flagging only).
- Per-service (S2 vs. S3) authorization scoping (G13 — explicitly deferred).
- Any pricing, IV, Greeks, volatility, or feature-engineering computation inside Service 1.
