package com.marketdata.datalake.job;

import com.marketdata.datalake.derive.DerivationTaskResult;
import com.marketdata.datalake.derive.DerivationTaskSpec;
import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers two things {@link com.marketdata.datalake.derive.DerivationTaskProcessorTest}
 * cannot: (1) JSON (de)serialization of {@link DerivationTaskSpec} the way the real
 * {@code main()} entrypoint receives it via {@code DERIVATION_JOB_TASKS_JSON}, and (2)
 * that {@link DatasetDerivationJob#buildPipeline} is a genuinely valid Flink job graph
 * that executes correctly on a real (mini) Flink runtime, not just plain-Java logic
 * called directly.
 */
class DatasetDerivationJobTest {

    @org.junit.jupiter.api.extension.RegisterExtension
    static MiniClusterExtension miniCluster = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberSlotsPerTaskManager(2)
                    .setNumberTaskManagers(1)
                    .build());

    @TempDir
    Path tempDir;

    private IcebergBootstrapConfig icebergConfig;

    @BeforeEach
    void setUp() {
        COLLECTED.clear();
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        icebergConfig = new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog);
    }

    private Table loadTable() {
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());
        JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        return IcebergCatalogBootstrap.bootstrapTable(catalog);
    }

    private static Record oneMinuteRow(Schema schema, String canonicalInstrumentId, OffsetDateTime bucketStart) {
        Record record = GenericRecord.create(schema);
        record.setField("record_id", UUID.randomUUID().toString());
        record.setField("canonical_instrument_id", canonicalInstrumentId);
        record.setField("provider", "KITE");
        record.setField("provider_instrument_token", 123L);
        record.setField("exchange", "NSE");
        record.setField("segment", "EQ");
        record.setField("trading_symbol", "RELIANCE");
        record.setField("candle_interval", "1m");
        record.setField("bucket_start_time", bucketStart);
        record.setField("bucket_end_time", bucketStart.plusMinutes(1));
        record.setField("open", new BigDecimal("100.0000"));
        record.setField("high", new BigDecimal("105.0000"));
        record.setField("low", new BigDecimal("99.0000"));
        record.setField("close", new BigDecimal("102.0000"));
        record.setField("volume", 100L);
        record.setField("open_interest", 500L);
        record.setField("source_job_id", UUID.randomUUID().toString());
        record.setField("source_chunk_id", UUID.randomUUID().toString());
        record.setField("ingested_at", bucketStart);
        record.setField("schema_version", 2);
        record.setField("archive_sequence", 0);
        return record;
    }

    @Test
    void deserializesTaskSpecJsonRoundTrip() throws Exception {
        String json = "["
                + "{\"canonicalInstrumentId\":\"CANON-1\",\"provider\":\"KITE\",\"tradingDate\":\"2024-01-02\","
                + "\"sessionStart\":\"2024-01-02T03:45:00Z\",\"sessionEnd\":\"2024-01-02T10:00:00Z\","
                + "\"targetTimeFrameCodes\":[\"5m\",\"1h\"]}"
                + "]";

        List<DerivationTaskSpec> tasks = DatasetDerivationJob.deserializeTasks(json);

        assertThat(tasks).hasSize(1);
        DerivationTaskSpec task = tasks.get(0);
        assertThat(task.getCanonicalInstrumentId()).isEqualTo("CANON-1");
        assertThat(task.getProvider()).isEqualTo("KITE");
        assertThat(task.getTradingDate()).isEqualTo("2024-01-02");
        assertThat(task.getSessionStart()).isEqualTo(Instant.parse("2024-01-02T03:45:00Z"));
        assertThat(task.getSessionEnd()).isEqualTo(Instant.parse("2024-01-02T10:00:00Z"));
        assertThat(task.getTargetTimeFrameCodes()).containsExactly("5m", "1h");
    }

    @Test
    void buildPipelineExecutesOnMiniClusterAndPublishesDerivedCandles() throws Exception {
        Table table = loadTable();
        OffsetDateTime sessionStartOdt = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC);
        List<Record> oneMinRows = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            oneMinRows.add(oneMinuteRow(table.schema(), "CANON-1", sessionStartOdt.plusMinutes(i)));
        }
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, oneMinRows);
        table.refresh();

        Instant sessionStart = sessionStartOdt.toInstant();
        Instant sessionEnd = sessionStart.plus(Duration.ofHours(6).plusMinutes(15));
        DerivationTaskSpec task = new DerivationTaskSpec(
                "CANON-1", "KITE", "2024-01-02", sessionStart, sessionEnd, List.of("5m"));

        Map<String, String> extraHadoopConfProperties =
                Map.of("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        streamEnv.setParallelism(1);
        DataStream<DerivationTaskResult> results = DatasetDerivationJob.buildPipeline(
                streamEnv, List.of(task), icebergConfig, null, extraHadoopConfProperties);
        results.addSink(new org.apache.flink.streaming.api.functions.sink.SinkFunction<>() {
            @Override
            public void invoke(DerivationTaskResult value, Context context) {
                COLLECTED.add(value);
            }
        });
        streamEnv.execute("test-derivation-job");

        assertThat(COLLECTED).hasSize(1);
        DerivationTaskResult result = COLLECTED.get(0);
        assertThat(result.isFailure()).isFalse();
        assertThat(result.getProducedCandleCount()).isEqualTo(1);

        table.refresh();
        List<Record> fiveMinRows = new ArrayList<>();
        try (CloseableIterable<Record> scanned = IcebergGenerics.read(table).build()) {
            for (Record record : scanned) {
                if ("5m".equals(record.getField("candle_interval"))) {
                    fiveMinRows.add(record);
                }
            }
        }
        assertThat(fiveMinRows).hasSize(1);
    }

    private static final List<DerivationTaskResult> COLLECTED =
            java.util.Collections.synchronizedList(new ArrayList<>());
}
