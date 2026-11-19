package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.model.ArchiveCandleRecord;
import com.marketdata.datalake.model.DlqEvent;
import com.marketdata.datalake.serde.ParsedEnvelope;
import com.marketdata.datalake.sink.ArchiveRecordRowConverter;
import com.marketdata.datalake.sink.ArchiveRowTableSchema;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.types.Row;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Flink MiniCluster-based integration test for the actual job graph logic
 * (validate -> route -> watermark -> Iceberg sink / DLQ sink), using a bounded
 * in-memory source instead of Kafka/Testcontainers and a local-filesystem Iceberg
 * warehouse instead of Garage - proving {@link RecordRouter}, the watermark
 * assignment, {@link ArchiveRecordRowConverter}, and the Iceberg {@code FlinkSink}
 * wiring genuinely work together end-to-end within a real (mini) Flink runtime,
 * which the plain-Java {@code IcebergCatalogBootstrapTest} cannot exercise.
 */
class DataLakeArchiveJobIntegrationTest {

    private static final List<DlqEvent> COLLECTED_DLQ_EVENTS =
            Collections.synchronizedList(new ArrayList<>());

    @org.junit.jupiter.api.extension.RegisterExtension
    static MiniClusterExtension miniCluster = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberSlotsPerTaskManager(2)
                    .setNumberTaskManagers(1)
                    .build());

    @TempDir
    Path tempDir;

    private IcebergBootstrapConfig icebergConfig;
    private org.apache.hadoop.conf.Configuration hadoopConf;

    @BeforeEach
    void setUp() {
        COLLECTED_DLQ_EVENTS.clear();
        // DATABASE_TO_UPPER=FALSE keeps H2 identifiers case-preserving (lowercase, as Iceberg's
        // JdbcCatalog DDL emits them). Without it, H2 folds unquoted identifiers to uppercase,
        // so a second JdbcCatalog instance's existing-column check (case-sensitive JDBC
        // metadata lookup) wrongly concludes migration columns are missing and re-issues
        // ALTER TABLE ADD COLUMN, failing with "duplicate column". Real JDBC catalogs
        // (Postgres/MySQL) do not exhibit this; this is purely an H2 test-harness artifact.
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        icebergConfig = new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog bootstrapCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        IcebergCatalogBootstrap.bootstrapTable(bootstrapCatalog);
    }

    @AfterEach
    void tearDown() {
        COLLECTED_DLQ_EVENTS.clear();
    }

    @Test
    void validRecordsReachIcebergAndInvalidRecordsReachDlq() throws Exception {
        List<ParsedEnvelope> input = new ArrayList<>();
        input.add(ParsedEnvelope.ofRecord(sampleRecord("rec-valid-1", 1_000L)));
        input.add(ParsedEnvelope.ofRecord(sampleRecord("rec-valid-2", 2_000L)));
        input.add(ParsedEnvelope.ofDlq(new DlqEvent(
                "{\"bad\":true}", "unit-test-injected-failure", Instant.now(),
                "marketdata.historical.archive", 0, 99L)));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<ParsedEnvelope> source = env.fromData(input);

        SingleOutputStreamOperator<ArchiveCandleRecord> validStream =
                source.process(new RecordRouter()).name("validate-and-route");
        DataStream<DlqEvent> dlqStream = validStream.getSideOutput(RecordRouter.DLQ_TAG);

        DataStream<ArchiveCandleRecord> watermarked = validStream.assignTimestampsAndWatermarks(
                WatermarkStrategy.<ArchiveCandleRecord>forBoundedOutOfOrderness(Duration.ofMinutes(1))
                        .withTimestampAssigner((r, ts) -> r.getBucketStartTime().toEpochMilli()));

        DataStream<Row> rowStream = watermarked
                .map(ArchiveRecordRowConverter::toRow)
                .returns(ArchiveRowTableSchema.ROW_TYPE_INFO)
                .name("to-iceberg-row");

        CatalogLoader catalogLoader = IcebergCatalogBootstrap.createCatalogLoader(icebergConfig, hadoopConf);
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader,
                TableIdentifier.of(HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        FlinkSink.forRow(rowStream, ArchiveRowTableSchema.SCHEMA)
                .tableLoader(tableLoader)
                .upsert(false)
                .append();

        dlqStream.addSink(new CollectingDlqSink());

        env.execute("datalake-archive-job-integration-test");

        assertThat(COLLECTED_DLQ_EVENTS).hasSize(1);
        assertThat(COLLECTED_DLQ_EVENTS.get(0).getFailureReason()).isEqualTo("unit-test-injected-failure");

        JdbcCatalog readCatalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        Table table = readCatalog.loadTable(TableIdentifier.of(
                HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        try (CloseableIterable<Record> result = IcebergGenerics.read(table).build()) {
            List<Record> records = StreamSupport.stream(result.spliterator(), false).toList();
            assertThat(records).hasSize(2);
            assertThat(records.stream().map(r -> r.getField("record_id")))
                    .containsExactlyInAnyOrder("rec-valid-1", "rec-valid-2");
        }
    }

    private ArchiveCandleRecord sampleRecord(String recordId, long volume) {
        ArchiveCandleRecord record = new ArchiveCandleRecord();
        record.setSchemaVersion(1);
        record.setRecordId(recordId);
        record.setCanonicalInstrumentId(UUID.randomUUID().toString());
        record.setProvider("KITE");
        record.setProviderInstrumentToken(738561L);
        record.setExchange("NSE");
        record.setSegment("EQ");
        record.setTradingSymbol("RELIANCE");
        record.setInterval("DAY");
        Instant start = Instant.parse("2024-03-01T09:15:00Z");
        record.setBucketStartTime(start);
        record.setBucketEndTime(start.plus(1, ChronoUnit.DAYS));
        record.setOpen(new BigDecimal("2500.00"));
        record.setHigh(new BigDecimal("2550.00"));
        record.setLow(new BigDecimal("2490.00"));
        record.setClose(new BigDecimal("2510.00"));
        record.setVolume(volume);
        record.setOpenInterest(null);
        record.setSourceJobId(UUID.randomUUID().toString());
        record.setSourceChunkId(UUID.randomUUID().toString());
        record.setIngestedAt(Instant.now());
        record.setSourceSystem("s1-historical-backfill");
        return record;
    }

    private static final class CollectingDlqSink implements SinkFunction<DlqEvent> {
        private static final long serialVersionUID = 1L;

        @Override
        public void invoke(DlqEvent value, Context context) {
            COLLECTED_DLQ_EVENTS.add(value);
        }
    }
}
