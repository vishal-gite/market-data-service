# Runbooks

Operational procedures for common scenarios. Each assumes `docker-compose.yml`
as the deployment topology — see [`DEPLOYMENT_TOPOLOGY.md`](DEPLOYMENT_TOPOLOGY.md).

## Starting the stack (non-destructive)

```powershell
# Build the data-lake job jar first (required by flink-datalake-job-submit)
mvn -f flink-datalake/pom.xml package -DskipTests

docker compose up -d postgres redis kafka
docker compose up -d garage
docker compose up -d flink-checkpoint-dir-init flink-jobmanager flink-taskmanager
docker compose up -d flink-datalake-job-submit
docker compose up -d app
```

Always start infrastructure dependencies before `app`/Flink job submission;
`depends_on` conditions enforce health but starting in order avoids
unnecessary restart loops.

## Verifying runtime connectivity

```powershell
docker compose ps                                   # all services healthy?
docker compose logs -f app --tail 100                # app startup errors
curl http://localhost:8081/overview                  # Flink JobManager UI/REST reachable
curl http://localhost:8080/actuator/health            # app health
```

## Database unavailable (fallback spool)

The application spools ticks to
`MARKETDATA_PERSISTENCE_FALLBACK_SPOOL_DIR` /
`MARKETDATA_PERSISTENCE_EMERGENCY_SPOOL_DIR` on disk when TimescaleDB is
unreachable. On recovery:
1. Confirm `postgres` is healthy (`docker compose ps`).
2. Check application logs for spool-replay activity.
3. If replay does not occur automatically, inspect the recovery/checkpoint
   package (`src/main/java/com/marketdata/recovery/**`) for the replay entry
   point before manually intervening.

## Kafka unavailable (publication fallback)

Ticks/candles/events spool to
`MARKETDATA_PUBLISHING_FALLBACK_SPOOL_DIR` when Kafka is unreachable. Same
recovery approach: confirm Kafka health, then confirm spool replay in logs.

## Flink job stuck / not progressing

1. Check JobManager UI (`http://localhost:8081`) for job state.
2. Check TaskManager logs for exceptions.
3. For the bounded `DatasetDerivationJob`, check the Spring-side
   `DerivationOrchestrationService`/`DerivationJobStatusPoller` logs for
   submission/poll/timeout behavior — note KI-31: there is currently **no**
   stuck-RUNNING reclaim scheduler for `TIMEFRAME_DERIVATION` jobs (unlike
   export jobs), so a genuinely stuck job may require manual intervention
   (cancel via Flink REST/UI, then re-trigger).

## Garage (object storage) unavailable

Iceberg writes/reads will fail. Confirm `garage` container health and that
`infra/garage/garage.toml` bucket/region configuration matches
`DATALAKE_S3_BUCKET`/`AWS_REGION`. See `DEPLOYMENT_TOPOLOGY.md` for the
checksum-compatibility environment variables that must be set correctly.

## Correction / stale-partition backlog growing

1. Check `StalePartitionReprocessingScheduler` logs/metrics for processing
   rate vs. incoming correction-event rate.
2. Confirm the Kafka correction-event consumer group is not lagging
   (`KAFKA_CONSUMER_LAG` — see [`MONITORING.md`](MONITORING.md)).
3. Do not manually mark partitions "reconciled" without verifying the
   generation-guard logic — doing so risks incorrectly suppressing a newer,
   genuinely outstanding correction (see Critical Invariant 9 in
   [`../13-ai-enablement/CRITICAL_INVARIANTS.md`](../13-ai-enablement/CRITICAL_INVARIANTS.md)).

## Rolling back a bad deployment

1. `docker compose stop app`
2. Redeploy the previous known-good image/build.
3. Do **not** roll back a database migration as part of this — migrations
   are additive-only (see [`../05-data-platform/MIGRATION_HISTORY.md`](../05-data-platform/MIGRATION_HISTORY.md));
   rolling back application code does not require rolling back schema.

## Destructive Iceberg maintenance (compaction / expire-snapshots)

These are **disabled by default** and must only be enabled explicitly, and
only ever tested first against isolated disposable test tables — never
production tables. See [`../02-architecture/flink-iceberg/`](../02-architecture/flink-iceberg/)
for the maintenance job details before enabling.
