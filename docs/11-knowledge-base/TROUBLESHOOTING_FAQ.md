# Troubleshooting FAQ

For step-by-step runbooks, see [`../09-operations/RUNBOOKS.md`](../09-operations/RUNBOOKS.md).
This FAQ covers quick diagnostic questions.

**Q: My protected API calls return 401/403 even with a valid-looking token.**
Check that `service-api-token` (or equivalent config property) is actually
set in the running environment — `ServiceApiTokenFilter` rejects everything
if it is unset (see [`KNOWN_ISSUES.md`](KNOWN_ISSUES.md) KI-01).

**Q: A `*_FOUND` exception returns HTTP 500 instead of 404.**
Several not-found exceptions lack `@ResponseStatus`/a global handler (KI-02)
— this is a known gap, not a sign your request was malformed in some other way.

**Q: My Flink job submission fails with `NoResourceAvailableException`.**
The requested parallelism exceeds available task slots. Check
`flink-jobmanager`'s `/overview` endpoint for actual slot count before
setting `DERIVATION_JOB_PARALLELISM`.

**Q: A historical query for an old dataset revision seems to return newer data.**
This would violate a core invariant (never silently substitute a different
snapshot) — check `resolvedSnapshotId`/`truncated` in the response and compare
against the revision's recorded `produced_iceberg_snapshot_id`. If they
diverge, treat as a critical defect, not a configuration issue.

**Q: My export job's download link doesn't work.**
Presigned URLs expire — check the configured expiration and whether the job
status is `COMPLETED` vs. `FAILED`/stuck `RUNNING` (see
[`PENDING_WORK.md`](PENDING_WORK.md) for the recovery-scheduler stuck-job
sweep behavior).

**Q: Why does `mvn test` report 0 tests for some `*PostgresTest` classes?**
Some exist as scaffolding with no `@Test` methods yet (KI-08) — this is not a
skip, it's an empty file. Check the actual test source before trusting "0
failures" as verification.
