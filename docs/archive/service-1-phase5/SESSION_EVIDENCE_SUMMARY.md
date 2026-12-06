# Session Evidence Summary (Docker-runtime verification pass)

This note accompanies the evidence archive produced at the end of this session.
**The original "previously provided supplemental mandate" describing the exact
required evidence-ZIP contents/format was not present in this session's
available context/history** (only referenced by the resumed mandate, after a
network-disconnect interruption). Rather than fabricate compliance with an
unseen specification, this summary documents, plainly, the concrete evidence
actually produced and collected this session, so a human reviewer can confirm
or request a different packaging if the original supplemental mandate had
different requirements.

## What is included

- `EXECUTION_TRACKER.md` (copied as-is) — the authoritative, continuously
  maintained status record for all remediation items (rem-4.1-4.6) and Phase
  5.2-5.7 batches, including this session's real-Docker-runtime findings.
- `surefire-reports/` — raw JUnit XML/TXT output from the full main-module
  regression run with real infrastructure (Postgres/Kafka/Redis/Garage/Flink)
  live: **667/667 passing, 1 pre-existing unrelated `@Disabled` skip**.
- `flink-datalake-surefire-reports/` — raw output from the `flink-datalake`
  module's own test suite (68/68 passing at last full run).

## Real-infrastructure runtime evidence (this session)

1. **Docker availability**: confirmed mid-session (had genuinely been absent
   earlier in the mandate). `docker compose up -d garage flink-jobmanager
   flink-taskmanager app` executed non-destructively against the existing
   compose project — no volumes recreated, no `-v`/`down`/prune used.
2. **Garage**: logs show completed full-table sync across all internal Garage
   tables (`key`, `object`, `bucket_object_counter`, etc.) — healthy.
3. **Flink cluster**: `GET /overview` → `{"taskmanagers":1,"slots-total":2,...}`.
4. **Real `DatasetDerivationJob` submission**: rebuilt the
   `flink-datalake-job-1.0.0-SNAPSHOT-shaded.jar` from current source (prior jar
   on disk was stale), submitted via `flink run -d -m flink-jobmanager:8081`
   with real env vars pointing at the Postgres-JDBC Iceberg catalog and real
   Garage S3 endpoint/credentials. First attempt surfaced a genuine
   resource-sizing issue (`NoResourceAvailableException`, parallelism 4 >
   2 available slots); resubmitted with `DERIVATION_JOB_PARALLELISM=1`. Result:
   Flink job state **`FINISHED`** (JobID `4bd8dd0f71d714fe416241a9c24d5a47`).
   TaskManager logs confirm a real (non-mocked) execution: `S3FileIO` loaded,
   Iceberg table metadata refreshed from a real object in Garage
   (`s3://market-data-lake/warehouse/historical/candles/metadata/00001-....json`),
   a real filtered `SnapshotScan` executed, 0 matching data files found for the
   synthetic test instrument/date (correctly exercising the documented
   empty-result/no-commit path), task completed cleanly.
5. **Garage presigned-URL support**: independently confirmed via `boto3`
   (`s3v4` signing, path-style addressing): `PutObject` succeeded, a
   presigned `GET` URL was generated and successfully downloaded via `curl`;
   an **unsigned** request for the same object was correctly rejected with
   `403 AccessDenied`. Test object deleted afterward.
6. **App container**: the existing (pre-session, stale-image) `app` container
   was started and booted successfully end-to-end, connecting to real
   Postgres/Kafka/Redis (Instrument Resolver hot-reload of 121,085
   instruments, Kafka admin client connected, Tomcat up on 8080).
   `/actuator/health` reports `DOWN` only due to a pre-existing, unrelated
   volume-permission issue (historical-archive spool directory) and the
   expected absence of live broker credentials — not a regression from this
   session's code, and not investigated further since this is a stale image
   unrelated to this session's changes.

## Known, explicitly-stated remaining gaps (not silently closed)

- The Spring app's own `FlinkRestClient`/`DerivationOrchestrationService` code
  path has not itself been used to trigger a live submission (only the
  equivalent `flink run` CLI path was exercised, hitting the same REST API via
  a different HTTP client).
- No populated-data (non-empty-result) derivation run with real OHLCV output
  at volume has been executed against the live cluster.
- The app's own `ParquetExportClient`/`ExportJobExecutionService` Java code
  path (as opposed to the boto3 proxy test above) has not been exercised live;
  this needs a populated research-dataset-revision with real archived data,
  which was not set up this session.
- `JdbcExportJobRepositoryPostgresTest` (and a few sibling `*PostgresTest`
  files) currently contain no `@Test` methods — they exist as scaffolding from
  an earlier pass and report "Tests run: 0" rather than failing; this is a
  genuine remaining gap, not a false positive.
- Real testcontainers-to-Docker resolution from inside the Maven/Java process
  fails on this Windows host even though the `docker` CLI itself works fine
  (an npipe/driver-resolution quirk); the existing embedded-Postgres test
  fallback was used instead and gives real-Postgres-engine coverage, but is
  not literally "testcontainers against the live `postgres` container."
