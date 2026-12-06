package com.marketdata.datalake.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.marketdata.datalake.derive.DerivationTaskProcessor;
import com.marketdata.datalake.derive.DerivationTaskResult;
import com.marketdata.datalake.derive.DerivationTaskSpec;
import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Batch 5.2 bounded Flink job: derives 3m/5m/10m/15m/30m/1h/1d candles from already-archived,
 * authoritative 1-minute Iceberg rows and publishes them atomically back into {@code
 * historical.candles}, one Iceberg snapshot per {@link DerivationTaskSpec} (instrument +
 * trading date), reusing the already-hardened rem-4.3/rem-4.4 {@code IcebergRowDeltaWriter}
 * for authoritative selection and idempotent, concurrency-safe publication.
 *
 * <p><b>Execution model (see {@code docs/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md}
 * section 2, Decision D8):</b> submitted to the existing session cluster via the same {@code
 * flink run} pattern as {@code DataLakeArchiveJob}/{@code IcebergCompactionJob}, triggered on a
 * schedule by the Spring application rather than running continuously. Each task (one
 * instrument/date pair) is processed as an independent, parallel {@code DataStream} element --
 * this gives real distributed parallelism along the natural partitioning granularity of this
 * workload (instrument x date) without requiring a custom Iceberg {@code RowData} source
 * connector; each parallel subtask performs its own narrowly-scoped Iceberg read (one instrument,
 * one day) and its own atomic write-back, so task failures are isolated to the one instrument/
 * date pair that failed and do not affect any other task in the same job run.</p>
 *
 * <p><b>Configuration</b> is supplied as a JSON array of {@link DerivationTaskSpec} via either
 * the {@code DERIVATION_JOB_TASKS_FILE} environment variable (a path readable from every
 * TaskManager, e.g. a shared/NFS/S3 location -- the production deployment mechanism) or {@code
 * DERIVATION_JOB_TASKS_JSON} (the literal JSON, convenient for small task batches and for tests).
 * Session-boundary resolution (holidays, special/shortened sessions) is performed by the caller
 * (the Spring orchestration service) and baked into each task's {@code sessionStart}/{@code
 * sessionEnd} -- this job itself has no calendar awareness (see {@link DerivationTaskSpec}
 * class javadoc).</p>
 */
public final class DatasetDerivationJob {

    private static final Logger log = LoggerFactory.getLogger(DatasetDerivationJob.class);

    private DatasetDerivationJob() {
    }

    public static void main(String[] args) throws Exception {
        java.util.Map<String, String> env = System.getenv();
        IcebergBootstrapConfig icebergConfig = IcebergBootstrapConfig.fromEnv(env);
        List<DerivationTaskSpec> tasks = loadTasks(env);
        Long pinnedSnapshotId = env.containsKey("DERIVATION_JOB_PINNED_SNAPSHOT_ID")
                ? Long.parseLong(env.get("DERIVATION_JOB_PINNED_SNAPSHOT_ID"))
                : null;
        int parallelism = Integer.parseInt(env.getOrDefault("DERIVATION_JOB_PARALLELISM", "4"));

        if (tasks.isEmpty()) {
            log.warn("DatasetDerivationJob: no tasks configured (DERIVATION_JOB_TASKS_FILE / "
                    + "DERIVATION_JOB_TASKS_JSON empty or absent); exiting without submitting a job graph.");
            return;
        }

        StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        streamEnv.setParallelism(parallelism);

        buildPipeline(streamEnv, tasks, icebergConfig, pinnedSnapshotId);

        log.info("Starting DatasetDerivationJob: {} task(s), parallelism={}, pinnedSnapshotId={}",
                tasks.size(), parallelism, pinnedSnapshotId);
        streamEnv.execute("dataset-derivation-job");
    }

    /** Extracted from {@link #main} so the job graph can be built/inspected without execution (test seam). */
    static DataStream<DerivationTaskResult> buildPipeline(
            StreamExecutionEnvironment streamEnv,
            List<DerivationTaskSpec> tasks,
            IcebergBootstrapConfig icebergConfig,
            Long pinnedSnapshotId
    ) {
        return buildPipeline(streamEnv, tasks, icebergConfig, pinnedSnapshotId, java.util.Map.of());
    }

    static DataStream<DerivationTaskResult> buildPipeline(
            StreamExecutionEnvironment streamEnv,
            List<DerivationTaskSpec> tasks,
            IcebergBootstrapConfig icebergConfig,
            Long pinnedSnapshotId,
            java.util.Map<String, String> extraHadoopConfProperties
    ) {
        return streamEnv.fromCollection(tasks)
                .map(new DerivationTaskMapFunction(icebergConfig, pinnedSnapshotId, extraHadoopConfProperties))
                .name("derive-timeframes")
                .returns(DerivationTaskResult.class);
    }

    private static List<DerivationTaskSpec> loadTasks(java.util.Map<String, String> env) throws Exception {
        String json;
        if (env.containsKey("DERIVATION_JOB_TASKS_FILE")) {
            json = Files.readString(Path.of(env.get("DERIVATION_JOB_TASKS_FILE")), StandardCharsets.UTF_8);
        } else if (env.containsKey("DERIVATION_JOB_TASKS_JSON")) {
            json = env.get("DERIVATION_JOB_TASKS_JSON");
        } else {
            return List.of();
        }
        return deserializeTasks(json);
    }

    static List<DerivationTaskSpec> deserializeTasks(String json) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule());
        mapper.registerModule(new SimpleModule());
        DerivationTaskSpec[] array = mapper.readValue(json, DerivationTaskSpec[].class);
        return List.of(array);
    }

    /**
     * Opens one Iceberg catalog/table connection per parallel subtask (Flink's {@code
     * RichFunction} lifecycle) and delegates the actual per-task work to {@link
     * DerivationTaskProcessor} -- the Flink-free, independently unit-testable core.
     */
    static final class DerivationTaskMapFunction extends RichMapFunction<DerivationTaskSpec, DerivationTaskResult> {

        private static final long serialVersionUID = 1L;

        private final IcebergBootstrapConfig icebergConfig;
        private final Long pinnedSnapshotId;
        private final java.util.Map<String, String> extraHadoopConfProperties;

        private transient Table table;
        private transient DerivationTaskProcessor processor;

        DerivationTaskMapFunction(IcebergBootstrapConfig icebergConfig, Long pinnedSnapshotId) {
            this(icebergConfig, pinnedSnapshotId, java.util.Map.of());
        }

        /** Test seam: allows injecting extra Hadoop {@code Configuration} key/value overrides
         * (e.g. {@code fs.file.impl=WindowsSafeLocalFileSystem} for Docker-free local-filesystem
         * tests on Windows); production always uses the 2-arg path (no overrides). */
        DerivationTaskMapFunction(
                IcebergBootstrapConfig icebergConfig, Long pinnedSnapshotId, java.util.Map<String, String> extraHadoopConfProperties) {
            this.icebergConfig = icebergConfig;
            this.pinnedSnapshotId = pinnedSnapshotId;
            this.extraHadoopConfProperties = extraHadoopConfProperties;
        }

        @Override
        public void open(Configuration parameters) {
            org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
            extraHadoopConfProperties.forEach(hadoopConf::set);
            JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
            this.table = catalog.loadTable(TableIdentifier.of(
                    HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));
            this.processor = new DerivationTaskProcessor();
        }

        @Override
        public DerivationTaskResult map(DerivationTaskSpec task) {
            return processor.process(table, task, pinnedSnapshotId);
        }
    }
}

