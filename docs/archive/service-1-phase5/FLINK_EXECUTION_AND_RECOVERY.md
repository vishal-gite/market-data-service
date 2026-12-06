# Flink Execution and Recovery (Final)

Resolves Correction Item 5 / Decision D8. Grounded in confirmed findings: an existing streaming job + one-shot submitter container pattern exists; no bounded/batch job or scheduler exists.

## 1. Confirmed existing pattern (unchanged, reused as the template)

- `docker-compose.yml`: `flink-jobmanager` + `flink-taskmanager` (session cluster, `flink:1.20.5-scala_2.12-java17`), plus `flink-datalake-job-submit` — a one-shot container running `flink run -d -m flink-jobmanager:8081 /opt/flink/usrlib/flink-datalake-job.jar`, built via `mvn -f flink-datalake/pom.xml package`.
- `DataLakeArchiveJob` is an always-on `StreamExecutionEnvironment` job with `EXACTLY_ONCE` checkpointing (60s interval), externalized checkpoint retention.

## 2. New bounded derivation/reconciliation job — execution proposal (Decision D8 resolved)

**Decision: run the new timeframe-derivation and correction-reconciliation logic as a second, separate bounded Flink job (`DatasetDerivationJob`), submitted to the same existing session cluster via the same `flink run` pattern, triggered on a schedule rather than running continuously.**

Rationale:
- The existing session cluster (`flink-jobmanager`/`flink-taskmanager`) already exists and has spare capacity assumption; introducing a second **session cluster** or switching to Application Mode/Kubernetes Operator would be new infrastructure not justified by current evidence (no scale data suggests the existing cluster is saturated — unverified, to be confirmed by runtime benchmarking before any such change).
- A bounded job (reads a fixed Iceberg snapshot range, processes, commits, exits) is architecturally simpler to reason about for correctness (idempotency per run) than an always-on streaming derivation job, and matches the batch nature of "derive 3m/10m/30m/1h/1d from already-archived 1m data" — there is no requirement for sub-second derivation latency.
- **Trigger mechanism**: since no Flink scheduler/SQL gateway exists, and introducing one is not justified by current scale evidence, the job is triggered by the **existing Spring application's `@Scheduled` mechanism** (same pattern already used for the Phase 4.3 manifest-publication-recovery scheduler) — the Spring app invokes `flink run` against the JobManager's REST API (or shells out to the same `flink run` CLI pattern used by the existing submit container) on a cron schedule (e.g. every N minutes, checking for pending `stale_candle_partitions` / new coverage-ledger completions) rather than Flink self-scheduling.
- This avoids introducing a new orchestration technology (no Airflow/Kubernetes CronJob/Flink Operator) while still giving bounded, observable, restartable executions — consistent with "no new infrastructure without justification."

Marked: **PROPOSED** (technical direction is clear and low-risk, but the exact trigger-polling interval and REST-vs-CLI submission mechanism should be validated once Docker/Flink runtime access is available — see §4).

## 3. Monitoring, retry, and recovery

- **Monitoring**: `dataset_processing_jobs.status` (RUNNING/COMPLETED/FAILED) is the source of truth visible to the Spring app without querying Flink directly; the triggering scheduler polls Flink's REST API (`/jobs/{jobid}`) for actual cluster-side completion and updates the Postgres row accordingly — two independent signals (Flink's own job status, and the Postgres completion record written by the job itself per `DATASET_VERSIONING_AND_LINEAGE.md` §6) are reconciled by the scheduler, catching the case where Flink reports success but the job crashed before committing lineage (treated as a **failure** requiring retry, since lineage-before-completion is the authoritative contract).
- **Retry**: on detected failure (either Flink-reported failure or Flink-success-without-Postgres-completion), the scheduler re-submits the same idempotency key (per `DATASET_VERSIONING_AND_LINEAGE.md` §4) — safe to retry because derivation and reconciliation are both designed to be idempotent (§2.4 of `TIMEFRAME_AND_CORRECTION_SEMANTICS.md`).
- **Failure isolation**: a `dataset_processing_jobs` failure never changes `historical_backfill_jobs.status` or `historical_coverage_ledger` state — these remain fully independent, consistent with the existing system's separation of concerns (confirmed: backfill-job status and manifest-publication status are already independent in the current code).
- **Checkpointing for the new job**: since it is bounded (not always-on streaming), Flink's traditional continuous checkpointing is less critical; the job instead relies on **transactional commit points** (Iceberg commit + Postgres lineage transaction, per the versioning doc) as its true recovery boundary, with Flink-level checkpointing enabled defensively at a coarser interval if the job's internal processing is long-running enough to benefit from it (to be tuned based on actual measured job duration).

## 4. Design-time vs. operationally verified — explicit separation

**Design-time (this document):** the execution model above is a coherent, low-risk proposal consistent with the existing deployment pattern.

**NOT operationally verified (no Docker available in this environment during this analysis):**
- Whether the existing session cluster has spare task-slot capacity for a second job type running concurrently with the streaming archive job.
- Actual `flink run` REST-based submission reliability/latency from a Spring-scheduled trigger.
- Real compaction behavior (`IcebergCompactionJob`'s `RewriteDataFiles`) under production file-count/size distributions — confirmed test-only (wiring-tested, not behavior-verified) per `CURRENT_STATE_VALIDATED.md`.
- Actual checkpoint recovery behavior for the new bounded job under a simulated TaskManager failure.

These four items must be added to the Phase 4/5 runtime validation backlog and are **blocking for production rollout of Batch 5.1/5.2**, but **not blocking for writing and unit/integration-testing the code itself** (see `IMPLEMENTATION_ROADMAP_FINAL.md` for the explicit split).
