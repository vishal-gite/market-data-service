package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.RewriteManifests;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.maintenance.api.ExpireSnapshots;
import org.apache.iceberg.flink.maintenance.api.JdbcLockFactory;
import org.apache.iceberg.flink.maintenance.api.RewriteDataFiles;
import org.apache.iceberg.flink.maintenance.api.TableMaintenance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Phase 3 Task 5.1 (Risk R10): {@code DataLakeArchiveJob} commits a new Iceberg
 * snapshot/Parquet file on every checkpoint with no compaction, so small files
 * accumulate indefinitely (see docs/service-1-audit/ARCHITECTURAL_GAPS_AND_RISK_REGISTER.md
 * R10, STORAGE_KAFKA_FLINK_ICEBERG_AUDIT.md §8).
 *
 * <p>This is a second, independent, periodically-run Flink job entrypoint — it is
 * NOT embedded in {@code DataLakeArchiveJob}'s always-on streaming graph, because
 * compaction is a maintenance operation that should run on its own schedule (e.g. a
 * Kubernetes CronJob or a one-shot {@code flink run}) against the same Iceberg table,
 * not compete for resources inside the continuously-running ingestion job. It uses
 * the Flink-native {@code org.apache.iceberg.flink.maintenance.api.TableMaintenance}
 * API (bundled in {@code iceberg-flink-runtime-1.20}, already a dependency of this
 * module), so no new dependency was introduced.
 *
 * <p>{@link JdbcLockFactory} reuses the same Postgres JDBC catalog connection as
 * {@code IcebergCatalogBootstrap} (a dedicated {@code flink_maintenance_lock} table is
 * created on first use) so that only one compaction run can be in-flight for the
 * table at a time, even if this job is invoked concurrently by an external scheduler.
 *
 * <p>Batch 5.3 Iceberg-maintenance extension: alongside {@link RewriteDataFiles} this job
 * also wires {@link ExpireSnapshots} into the same streaming {@link TableMaintenance}
 * pipeline, and runs a one-shot {@link RewriteManifests} action against the table at
 * startup. {@code RewriteManifests} only reorganizes manifest metadata (no data-file or
 * snapshot deletion), so it is safe to default-enable. {@code ExpireSnapshots} actually
 * deletes expired snapshots and their orphaned data files, so per the owner's mandate it
 * is gated behind {@code COMPACTION_EXPIRE_SNAPSHOTS_ENABLED} and is disabled by default
 * until explicitly authorized in an environment's configuration.
 */
public final class IcebergCompactionJob {

    private static final Logger log = LoggerFactory.getLogger(IcebergCompactionJob.class);

    private IcebergCompactionJob() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> env = System.getenv();

        IcebergBootstrapConfig icebergConfig = IcebergBootstrapConfig.fromEnv(env);
        long targetFileSizeBytes = Long.parseLong(env.getOrDefault("COMPACTION_TARGET_FILE_SIZE_BYTES",
                Long.toString(512L * 1024 * 1024)));
        int minInputFiles = Integer.parseInt(env.getOrDefault("COMPACTION_MIN_INPUT_FILES", "5"));
        long rateLimitMinutes = Long.parseLong(env.getOrDefault("COMPACTION_RATE_LIMIT_MINUTES", "60"));
        boolean expireSnapshotsEnabled = Boolean.parseBoolean(env.getOrDefault("COMPACTION_EXPIRE_SNAPSHOTS_ENABLED", "false"));
        long expireMaxSnapshotAgeMinutes = Long.parseLong(env.getOrDefault("COMPACTION_EXPIRE_MAX_SNAPSHOT_AGE_MINUTES",
                Long.toString(7L * 24 * 60)));
        int expireRetainLastN = Integer.parseInt(env.getOrDefault("COMPACTION_EXPIRE_RETAIN_LAST_N", "10"));
        boolean manifestRewriteEnabled = Boolean.parseBoolean(env.getOrDefault("COMPACTION_MANIFEST_REWRITE_ENABLED", "true"));

        StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();

        CatalogLoader catalogLoader = com.marketdata.datalake.iceberg.IcebergCatalogBootstrap.createCatalogLoader(icebergConfig);
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader,
                TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        JdbcLockFactory lockFactory = buildLockFactory(icebergConfig);

        tableLoader.open();
        try {
            rewriteManifestsIfEnabled(tableLoader.loadTable(), manifestRewriteEnabled);
        } finally {
            tableLoader.close();
        }

        buildMaintenancePipeline(streamEnv, tableLoader, lockFactory, targetFileSizeBytes, minInputFiles, rateLimitMinutes,
                expireSnapshotsEnabled, expireMaxSnapshotAgeMinutes, expireRetainLastN);

        log.info("Starting IcebergCompactionJob: table={}.{} targetFileSizeBytes={} minInputFiles={} rateLimitMinutes={} "
                        + "expireSnapshotsEnabled={} expireMaxSnapshotAgeMinutes={} expireRetainLastN={} manifestRewriteEnabled={}",
                HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME,
                targetFileSizeBytes, minInputFiles, rateLimitMinutes,
                expireSnapshotsEnabled, expireMaxSnapshotAgeMinutes, expireRetainLastN, manifestRewriteEnabled);
        streamEnv.execute("historical-data-lake-compaction");
    }

    /**
     * One-shot, non-destructive manifest reorganization using the core Iceberg table API
     * (not the streaming {@code TableMaintenance} pipeline: {@code RewriteManifests} is not
     * offered as a Flink-native maintenance task in the bundled {@code iceberg-flink-runtime}
     * version, but the underlying core action is available and safe to invoke directly against
     * the loaded {@link Table} since it only merges/splits manifest files and never deletes
     * snapshots or data files). No-ops cleanly (throws nothing, commits nothing) when there is
     * nothing to rewrite, e.g. against a freshly bootstrapped empty table.
     */
    static void rewriteManifestsIfEnabled(Table table, boolean enabled) {
        if (!enabled) {
            log.info("Skipping Iceberg manifest rewrite: COMPACTION_MANIFEST_REWRITE_ENABLED=false");
            return;
        }
        if (table.currentSnapshot() == null) {
            log.info("Skipping Iceberg manifest rewrite: table {} has no snapshots yet", table.name());
            return;
        }
        RewriteManifests rewriteManifests = table.rewriteManifests();
        rewriteManifests.commit();
        log.info("Completed Iceberg manifest rewrite for table {}", table.name());
    }

    /**
     * Reuses the same Postgres JDBC catalog connection parameters for the maintenance lock
     * table. {@code INIT_LOCK_TABLES_PROPERTY} is required: without it {@code JdbcLockFactory}
     * assumes the {@code flink_maintenance_lock} table already exists and fails the first time
     * it checks lock state on a fresh database.
     */
    static JdbcLockFactory buildLockFactory(IcebergBootstrapConfig icebergConfig) {
        Map<String, String> lockProperties = new HashMap<>();
        lockProperties.put("jdbc.user", icebergConfig.jdbcUser());
        lockProperties.put("jdbc.password", icebergConfig.jdbcPassword());
        lockProperties.put(JdbcLockFactory.INIT_LOCK_TABLES_PROPERTY, "true");
        return new JdbcLockFactory(icebergConfig.jdbcUri(), "historical-candles-compaction", lockProperties);
    }

    /**
     * Builds the {@link TableMaintenance} job graph (extracted from {@link #main} so it can be
     * exercised directly by {@code IcebergCompactionJobTest} without needing a live Flink cluster
     * execution to validate the wiring).
     *
     * <p>Two independent trigger conditions are registered (a {@code TriggerEvaluator} requires
     * at least one): {@code scheduleOnCommitCount} fires compaction after enough new small-file
     * commits accumulate (the actual small-file-accumulation problem R10 describes), and
     * {@code scheduleOnInterval} is a time-based safety net so compaction still runs
     * periodically even during low-commit-volume periods.
     *
     * <p>{@link ExpireSnapshots} is only appended to the pipeline when {@code expireSnapshotsEnabled}
     * is {@code true} (default {@code false} per the owner's mandate: destructive retention
     * execution must stay opt-in). When disabled, the pipeline is identical to the pre-Batch-5.3
     * {@code RewriteDataFiles}-only graph.
     */
    static void buildMaintenancePipeline(
            StreamExecutionEnvironment streamEnv,
            TableLoader tableLoader,
            JdbcLockFactory lockFactory,
            long targetFileSizeBytes,
            int minInputFiles,
            long rateLimitMinutes,
            boolean expireSnapshotsEnabled,
            long expireMaxSnapshotAgeMinutes,
            int expireRetainLastN
    ) throws Exception {
        TableMaintenance.Builder builder = TableMaintenance.forTable(streamEnv, tableLoader, lockFactory)
                .rateLimit(Duration.ofMinutes(rateLimitMinutes))
                .add(RewriteDataFiles.builder()
                        .targetFileSizeBytes(targetFileSizeBytes)
                        .minInputFiles(minInputFiles)
                        .partialProgressEnabled(true)
                        .partialProgressMaxCommits(10)
                        .scheduleOnCommitCount(minInputFiles)
                        .scheduleOnInterval(Duration.ofMinutes(rateLimitMinutes)));

        if (expireSnapshotsEnabled) {
            builder = builder.add(ExpireSnapshots.builder()
                    .maxSnapshotAge(Duration.ofMinutes(expireMaxSnapshotAgeMinutes))
                    .retainLast(expireRetainLastN)
                    .scheduleOnInterval(Duration.ofMinutes(rateLimitMinutes)));
        } else {
            log.info("ExpireSnapshots maintenance task disabled (COMPACTION_EXPIRE_SNAPSHOTS_ENABLED=false)");
        }

        builder.append();
    }
}
