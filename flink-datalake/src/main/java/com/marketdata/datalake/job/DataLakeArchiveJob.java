package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.model.ArchiveCandleRecord;
import com.marketdata.datalake.model.DlqEvent;
import com.marketdata.datalake.serde.ArchiveRecordDeserializationSchema;
import com.marketdata.datalake.serde.DlqEventSerializationSchema;
import com.marketdata.datalake.serde.ParsedEnvelope;
import com.marketdata.datalake.sink.ArchiveRowTableSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;

/**
 * Phase 7 historical data-lake archival job:
 *
 * <pre>
 * Kafka (marketdata.historical.archive)
 *   -&gt; parse + independently re-validate (never trust the producer blindly)
 *   -&gt; split: valid records continue, invalid/malformed go to DLQ side output
 *   -&gt; event-time watermarks on bucket_start_time
 *   -&gt; Iceberg table sink (historical.candles) -&gt; Parquet files -&gt; Garage (S3)
 *   -&gt; DLQ side output -&gt; Kafka (marketdata.historical.archive.dlq)
 * </pre>
 *
 * <p>Entirely decoupled from the live S1 ingestion hot path - this job only reads
 * from Kafka and writes to Iceberg/Kafka; nothing here is in the synchronous path
 * of live tick processing or historical backfill chunk persistence (see
 * {@code HistoricalArchiveEventPublisher} in the main S1 project, which publishes
 * fire-and-forget after the TimescaleDB write already succeeded).</p>
 */
public final class DataLakeArchiveJob {

    private static final Logger log = LoggerFactory.getLogger(DataLakeArchiveJob.class);

    private DataLakeArchiveJob() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> env = System.getenv();

        String bootstrapServers = requireEnv(env, "KAFKA_BOOTSTRAP_SERVERS");
        String archiveTopic = env.getOrDefault("ARCHIVE_TOPIC", "marketdata.historical.archive");
        String dlqTopic = env.getOrDefault("ARCHIVE_DLQ_TOPIC", "marketdata.historical.archive.dlq");
        String consumerGroup = env.getOrDefault("ARCHIVE_CONSUMER_GROUP", "flink-datalake-archive-job");
        long checkpointIntervalMs = Long.parseLong(env.getOrDefault("CHECKPOINT_INTERVAL_MS", "60000"));
        long maxOutOfOrdernessMinutes = Long.parseLong(env.getOrDefault("MAX_OUT_OF_ORDERNESS_MINUTES", "10"));

        IcebergBootstrapConfig icebergConfig = IcebergBootstrapConfig.fromEnv(env);

        // Bootstrap the namespace/table once at job startup via a short-lived direct
        // catalog connection (separate from the per-task CatalogLoader used by the sink).
        ArchiveRowTableSchema.Projection archiveSchema;
        try (JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig)) {
            archiveSchema = ArchiveRowTableSchema.projectTo(IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog).schema());
        }

        StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();

        // Checkpointing: exactly-once, with a reasonable minimum pause to avoid
        // overlapping checkpoints saturating I/O, and a bounded restart strategy so a
        // persistently failing job does not retry forever and mask an operational issue.
        streamEnv.enableCheckpointing(checkpointIntervalMs, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpointConfig = streamEnv.getCheckpointConfig();
        checkpointConfig.setMinPauseBetweenCheckpoints(checkpointIntervalMs / 2);
        checkpointConfig.setCheckpointTimeout(checkpointIntervalMs * 5);
        checkpointConfig.setTolerableCheckpointFailureNumber(3);
        checkpointConfig.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        streamEnv.setRestartStrategy(RestartStrategies.fixedDelayRestart(5, Duration.ofSeconds(30).toMillis()));

        KafkaSource<ParsedEnvelope> kafkaSource = archiveSource(bootstrapServers, archiveTopic, consumerGroup).build();

        DataStream<ParsedEnvelope> rawStream = streamEnv.fromSource(
                kafkaSource, WatermarkStrategy.noWatermarks(), "historical-archive-kafka-source");

        SingleOutputStreamOperator<ArchiveCandleRecord> validStream = rawStream
                .process(new RecordRouter())
                .name("validate-and-route");

        DataStream<DlqEvent> dlqStream = validStream.getSideOutput(RecordRouter.DLQ_TAG);

        DataStream<ArchiveCandleRecord> watermarkedStream = validStream.assignTimestampsAndWatermarks(
                WatermarkStrategy.<ArchiveCandleRecord>forBoundedOutOfOrderness(
                                Duration.ofMinutes(maxOutOfOrdernessMinutes))
                        .withTimestampAssigner((record, recordTimestamp) -> record.getBucketStartTime().toEpochMilli()));

        DataStream<Row> rowStream = watermarkedStream
                .map(archiveSchema.converter())
                .returns(archiveSchema.rowType())
                .name("to-iceberg-row");

        CatalogLoader catalogLoader = IcebergCatalogBootstrap.createCatalogLoader(icebergConfig);
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader,
                TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        FlinkSink.forRow(rowStream, archiveSchema.schema())
                .tableLoader(tableLoader)
                .upsert(false)
                .append();

        KafkaSink<DlqEvent> dlqSink = KafkaSink.<DlqEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(new DlqEventSerializationSchema(dlqTopic))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
        dlqStream.sinkTo(dlqSink).name("archive-dlq-sink");

        log.info("Starting DataLakeArchiveJob: topic={} dlqTopic={} table={}.{}", archiveTopic, dlqTopic,
                HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME);
        streamEnv.execute("historical-data-lake-archive");
    }

    static org.apache.flink.connector.kafka.source.KafkaSourceBuilder<ParsedEnvelope> archiveSource(
            String bootstrapServers, String archiveTopic, String consumerGroup) {
        return KafkaSource.<ParsedEnvelope>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(archiveTopic)
                .setGroupId(consumerGroup)
                .setProperty("isolation.level", "read_committed")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST))
                .setDeserializer(new ArchiveRecordDeserializationSchema());
    }

    private static String requireEnv(Map<String, String> env, String key) {
        String value = env.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing required environment variable: " + key);
        }
        return value;
    }
}
