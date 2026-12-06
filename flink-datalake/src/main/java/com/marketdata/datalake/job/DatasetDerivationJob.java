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
 * <p><b>Configuration (Part 1 residual remediation item 4 correction):</b> the actual
 * production submission path ({@code FlinkRestClient#submitJob}) sends the task-spec JSON as
 * {@code programArgsList[0]} via the JobManager's {@code /jars/:id/run} REST call -- TaskManager
 * environment variables are fixed for the cluster's lifetime and cannot vary per submission, so
 * {@code main(String[] args)} now reads {@code args[0]} first. {@code DERIVATION_JOB_TASKS_FILE}
 * / {@code DERIVATION_JOB_TASKS_JSON} env vars remain a fallback for local/manual {@code flink
 * run} invocations. {@code args[1]} (or {@code DERIVATION_JOB_RESULTS_FILE}) is the shared path
 * {@link DerivationResultFileSink} writes one JSON {@link DerivationTaskResult} line per task to,
 * which is this job's durable, job-specific commit evidence for the Spring-side poller. {@code
 * args[2]}, when present (Part 1 residual remediation item 6), is a deterministic Flink job name
 * derived from the submitting {@code dataset_processing_jobs} row id, so an "accepted by Flink
 * but external job id never persisted locally" submission can be reconciled by name via Flink's
 * {@code /jobs/overview} rather than blindly resubmitted as a possible duplicate run. Session-
 * boundary resolution (holidays, special/shortened sessions) is performed by the caller (the
 * Spring orchestration service) and baked into each task's {@code sessionStart}/{@code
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
        // Part 1 residual remediation (item 4): FlinkRestClient submits the tasks JSON (and,
        // when the Spring side opts in, a results-file path) as program arguments via the
        // JobManager's /jars/:id/run "programArgsList" -- NOT as TaskManager-process environment
        // variables, which are fixed for the lifetime of the cluster and cannot vary per
        // submission. Args therefore take precedence; DERIVATION_JOB_TASKS_FILE/_JSON remain
        // supported for local/manual `flink run` invocations that do pass env vars.
        String tasksJson = args.length > 0 ? args[0] : null;
        List<DerivationTaskSpec> tasks = tasksJson != null ? deserializeTasks(tasksJson) : loadTasks(env);
        String resultsFilePath = args.length > 1 ? args[1] : env.get("DERIVATION_JOB_RESULTS_FILE");
        // Part 1 residual remediation (item 6): args[2], when present, is a deterministic job
        // name derived from the dataset_processing_jobs row id (see
        // com.marketdata.historical.derivation.DerivationOrchestrationService). This lets the
        // Spring side reconcile an "accepted by Flink but flink_job_id never persisted locally"
        // submission via Flink's /jobs/overview (name is searchable there even though job id is
        // not known ahead of submission time) instead of blindly resubmitting a possible
        // duplicate.
        String jobName = args.length > 2 && args[2] != null && !args[2].isBlank() ? args[2] : "dataset-derivation-job";
        Long pinnedSnapshotId = env.containsKey("DERIVATION_JOB_PINNED_SNAPSHOT_ID")
                ? Long.parseLong(env.get("DERIVATION_JOB_PINNED_SNAPSHOT_ID"))
                : null;
        int parallelism = Integer.parseInt(env.getOrDefault("DERIVATION_JOB_PARALLELISM", "4"));

        if (tasks.isEmpty()) {
            log.warn("DatasetDerivationJob: no tasks configured (program arg / DERIVATION_JOB_TASKS_FILE / "
                    + "DERIVATION_JOB_TASKS_JSON empty or absent); exiting without submitting a job graph.");
            return;
        }

        StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        streamEnv.setParallelism(parallelism);

        DataStream<DerivationTaskResult> results = buildPipeline(streamEnv, tasks, icebergConfig, pinnedSnapshotId);
        if (resultsFilePath != null && !resultsFilePath.isBlank()) {
            results.addSink(new DerivationResultFileSink(resultsFilePath))
                    .setParallelism(1)
                    .name("derivation-results-sink");
        } else {
            log.warn("DatasetDerivationJob: no results file configured; per-task outcomes will not be "
                    + "durably recorded for Spring-side commit verification (Part 1 item 4).");
        }

        log.info("Starting DatasetDerivationJob '{}': {} task(s), parallelism={}, pinnedSnapshotId={}, resultsFile={}",
                jobName, tasks.size(), parallelism, pinnedSnapshotId, resultsFilePath);
        streamEnv.execute(jobName);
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

