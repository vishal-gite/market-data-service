# ADR-007: Asynchronous Parquet Export with Presigned-URL Download

## Context
Large dataset-revision exports (potentially many partitions/rows) cannot be
served synchronously within a single HTTP request without risking timeouts
and unbounded memory use.

## Decision
Implement export as an asynchronous job lifecycle (`export_jobs` table,
V29): a `POST` request returns 202 Accepted and a job ID; a background
`@Async` execution service resolves the revision's pinned snapshot, invokes
a bounded-memory Parquet writer subprocess (`ParquetExportWriter`), uploads
the result to Garage, and generates a presigned GET URL with a configurable
expiration. Clients poll a status endpoint and download via the presigned
URL once `COMPLETED`.

## Alternatives considered
- Synchronous streaming export — rejected: risks request timeouts and
  unbounded server-side memory for large exports.
- Direct credential-based S3 access for clients — rejected: presigned URLs
  avoid distributing long-lived storage credentials.

## Consequences
- A zero-row export never produces a physical Parquet file (Iceberg's
  `ParquetFileWriter` opens lazily on first row) — the writer special-cases
  this (`EXPORT_KEY=NONE`) rather than assuming a file always exists.
- A recovery scheduler (`ExportJobRecoveryScheduler`) force-fails and allows
  reclaiming jobs stuck `RUNNING` past a configurable threshold.
- The presigned-URL *mechanism* was independently RUNTIME VERIFIED via a
  direct `boto3` SigV4 test against live Garage; the application's own Java
  `S3Presigner` code path has not yet been exercised live end-to-end.

## Status
Accepted, implemented, CODE-LEVEL VERIFIED (Batch 5.6). See
[`../02-architecture/flink-iceberg/GARAGE_STORAGE.md`](../02-architecture/flink-iceberg/GARAGE_STORAGE.md).
