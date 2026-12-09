package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.iceberg.RollingOptionIcebergSchema;
import com.marketdata.datalake.model.ArchiveRollingOptionRecord;
import com.marketdata.datalake.model.DlqEvent;
import com.marketdata.datalake.serde.DlqEventSerializationSchema;
import com.marketdata.datalake.serde.RollingOptionArchiveRecordDeserializationSchema;
import com.marketdata.datalake.serde.RollingOptionParsedEnvelope;
import com.marketdata.datalake.sink.ArchiveRollingOptionRecordRowConverter;
import com.marketdata.datalake.sink.ArchiveRollingOptionRowTableSchema;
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
 * Batch 8 (closes KI-50) historical data-lake archival job for Dhan ATM-relative rolling-option
 * observations:
 *
 * <pre>
 * Kafka (marketdata.historical.rolling-option-archive)
 *   -&gt; parse one chunk-level event, flatten to one envelope per observation,
 *      independently re-validate each (never trust the producer blindly)
 *   -&gt; split: valid observations continue, invalid/malformed go to DLQ side output
 *   -&gt; event-time watermarks on observation_time
 *   -&gt; Iceberg table sink (historical.rolling_option_observations) -&gt; Parquet -&gt; Garage (S3)
 *   -&gt; DLQ side output -&gt; Kafka (marketdata.historical.rolling-option-archive.dlq)
 * </pre>
 *
 * <p>Deliberately a <strong>separate Flink job</strong> from {@link DataLakeArchiveJob} (own
 * Kafka source/topic, own DLQ topic, own Iceberg table sink, own checkpointing), submitted as a
 * second application in the same shaded jar via an explicit {@code -c} main-class override (the
 * jar's packaged manifest {@code Main-Class} stays pointed at {@code DataLakeArchiveJob} so the
 * existing candle-archival job submission is unaffected) -- entirely decoupled from the candle
 * archival pipeline and from the live S1 ingestion hot path.</p>
 */
public final class RollingOptionArchiveJob {

    private static final Logger log = LoggerFactory.getLogger(RollingOptionArchiveJob.class);

    private RollingOptionArchiveJob() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> env = System.getenv();

        String bootstrapServers = requireEnv(env, "KAFKA_BOOTSTRAP_SERVERS");
        String archiveTopic = env.getOrDefault(
                "ROLLING_OPTION_ARCHIVE_TOPIC", "marketdata.historical.rolling-option-archive");
        String dlqTopic = env.getOrDefault(
                "ROLLING_OPTION_ARCHIVE_DLQ_TOPIC", "marketdata.historical.rolling-option-archive.dlq");
        String consumerGroup = env.getOrDefault(
                "ROLLING_OPTION_ARCHIVE_CONSUMER_GROUP", "flink-datalake-rolling-option-archive-job");
        long checkpointIntervalMs = Long.parseLong(env.getOrDefault("CHECKPOINT_INTERVAL_MS", "60000"));
        long maxOutOfOrdernessMinutes = Long.parseLong(env.getOrDefault("MAX_OUT_OF_ORDERNESS_MINUTES", "10"));

        IcebergBootstrapConfig icebergConfig = IcebergBootstrapConfig.fromEnv(env);

        // Bootstrap the namespace/table once at job startup via a short-lived direct
        // catalog connection (separate from the per-task CatalogLoader used by the sink).
        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig);
        IcebergCatalogBootstrap.bootstrapRollingOptionTable(bootstrapCatalog);

        StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();

        streamEnv.enableCheckpointing(checkpointIntervalMs, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpointConfig = streamEnv.getCheckpointConfig();
        checkpointConfig.setMinPauseBetweenCheckpoints(checkpointIntervalMs / 2);
        checkpointConfig.setCheckpointTimeout(checkpointIntervalMs * 5);
        checkpointConfig.setTolerableCheckpointFailureNumber(3);
        checkpointConfig.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        streamEnv.setRestartStrategy(RestartStrategies.fixedDelayRestart(5, Duration.ofSeconds(30).toMillis()));

        KafkaSource<RollingOptionParsedEnvelope> kafkaSource = KafkaSource.<RollingOptionParsedEnvelope>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(archiveTopic)
                .setGroupId(consumerGroup)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST))
                .setDeserializer(new RollingOptionArchiveRecordDeserializationSchema())
                .build();

        DataStream<RollingOptionParsedEnvelope> rawStream = streamEnv.fromSource(
                kafkaSource, WatermarkStrategy.noWatermarks(), "rolling-option-archive-kafka-source");

        SingleOutputStreamOperator<ArchiveRollingOptionRecord> validStream = rawStream
                .process(new RollingOptionRecordRouter())
                .name("validate-and-route");

        DataStream<DlqEvent> dlqStream = validStream.getSideOutput(RollingOptionRecordRouter.DLQ_TAG);

        DataStream<ArchiveRollingOptionRecord> watermarkedStream = validStream.assignTimestampsAndWatermarks(
                WatermarkStrategy.<ArchiveRollingOptionRecord>forBoundedOutOfOrderness(
                                Duration.ofMinutes(maxOutOfOrdernessMinutes))
                        .withTimestampAssigner((record, recordTimestamp) -> record.getObservationTime().toEpochMilli()));

        DataStream<Row> rowStream = watermarkedStream
                .map(ArchiveRollingOptionRecordRowConverter::toRow)
                .returns(ArchiveRollingOptionRowTableSchema.ROW_TYPE_INFO)
                .name("to-iceberg-row");

        CatalogLoader catalogLoader = IcebergCatalogBootstrap.createCatalogLoader(icebergConfig);
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader,
                TableIdentifier.of(RollingOptionIcebergSchema.NAMESPACE, RollingOptionIcebergSchema.TABLE_NAME));

        FlinkSink.forRow(rowStream, ArchiveRollingOptionRowTableSchema.SCHEMA)
                .tableLoader(tableLoader)
                .upsert(false)
                .append();

        KafkaSink<DlqEvent> dlqSink = KafkaSink.<DlqEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(new DlqEventSerializationSchema(dlqTopic))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
        dlqStream.sinkTo(dlqSink).name("rolling-option-archive-dlq-sink");

        log.info("Starting RollingOptionArchiveJob: topic={} dlqTopic={} table={}.{}", archiveTopic, dlqTopic,
                RollingOptionIcebergSchema.NAMESPACE, RollingOptionIcebergSchema.TABLE_NAME);
        streamEnv.execute("historical-data-lake-rolling-option-archive");
    }

    private static String requireEnv(Map<String, String> env, String key) {
        String value = env.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing required environment variable: " + key);
        }
        return value;
    }
}
