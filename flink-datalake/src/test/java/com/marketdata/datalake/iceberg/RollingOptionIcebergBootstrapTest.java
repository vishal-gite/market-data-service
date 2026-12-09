package com.marketdata.datalake.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Rolling-option counterpart of {@link IcebergCatalogBootstrapTest} (Batch 8, closes KI-50):
 * proves the new {@code historical.rolling_option_observations} table's genuine Iceberg
 * metadata/snapshot/Parquet correctness, including round-tripping its nullable financial
 * fields exactly as null (not zero/defaulted).
 */
class RollingOptionIcebergBootstrapTest {

    @TempDir
    Path tempDir;

    private JdbcCatalog catalog;

    @BeforeEach
    void setUp() {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        IcebergBootstrapConfig config = new IcebergBootstrapConfig(
                jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());
        catalog = IcebergCatalogBootstrap.createCatalog(config, hadoopConf);
    }

    @AfterEach
    void tearDown() {
        if (catalog != null) {
            catalog.close();
        }
    }

    @Test
    void bootstrapCreatesTheRollingOptionTableIdempotentlyAndSeparatelyFromCandles() {
        Table rollingOptionTable = IcebergCatalogBootstrap.bootstrapRollingOptionTable(catalog);
        assertThat(rollingOptionTable.schema().columns()).hasSize(26);
        assertThat(rollingOptionTable.spec().fields()).hasSize(1);
        assertThat(rollingOptionTable.name()).contains(RollingOptionIcebergSchema.TABLE_NAME);

        // Calling bootstrap again must not fail and must load the same table (idempotent).
        Table reloaded = IcebergCatalogBootstrap.bootstrapRollingOptionTable(catalog);
        assertThat(reloaded.name()).isEqualTo(rollingOptionTable.name());

        // Bootstrapping the candle table alongside it must not collide -- separate tables,
        // same namespace (see RollingOptionIcebergSchema's javadoc).
        Table candleTable = IcebergCatalogBootstrap.bootstrapTable(catalog);
        assertThat(candleTable.name()).isNotEqualTo(rollingOptionTable.name());
    }

    @Test
    void writesAndReadsBackARealParquetDataFileWithNullableFieldsPreservedAsNull() throws Exception {
        Table table = IcebergCatalogBootstrap.bootstrapRollingOptionTable(catalog);

        OffsetDateTime observationTime = OffsetDateTime.of(2024, 1, 1, 9, 15, 0, 0, ZoneOffset.UTC);
        OffsetDateTime ingestedAt = OffsetDateTime.now(ZoneOffset.UTC);

        GenericRecord row = GenericRecord.create(table.schema());
        row.setField("record_id", "rec-1");
        row.setField("rolling_series_id", "22222222-2222-2222-2222-222222222222");
        row.setField("dataset_category", "ATM_RELATIVE_ROLLING_OPTION");
        row.setField("source_provider", "DHAN");
        row.setField("underlying_security_id", "13");
        row.setField("exchange_segment", "NSE_FNO");
        row.setField("instrument_type", "OPTIDX");
        row.setField("expiry_flag", "CURRENT");
        row.setField("expiry_code", 0);
        row.setField("strike_label", "ATM");
        row.setField("option_type", "CE");
        row.setField("observation_time", observationTime);
        row.setField("open", null);
        row.setField("high", null);
        row.setField("low", null);
        row.setField("close", new BigDecimal("105.0000"));
        row.setField("volume", null);
        row.setField("open_interest", null);
        row.setField("actual_strike", new BigDecimal("22000.0000"));
        row.setField("underlying_spot", null);
        row.setField("implied_volatility", null);
        row.setField("source_job_id", "job-1");
        row.setField("source_chunk_id", "chunk-1");
        row.setField("ingested_at", ingestedAt);
        row.setField("schema_version", 1);
        row.setField("interval_minutes", 5);

        OutputFile outputFile = table.io().newOutputFile(
                table.location() + "/data/test-" + UUID.randomUUID() + ".parquet");

        DataWriter<Record> writer = Parquet.writeData(outputFile)
                .schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite()
                .withSpec(PartitionSpec.unpartitioned())
                .build();
        try {
            writer.write(row);
        } finally {
            writer.close();
        }

        DataFile dataFile = writer.toDataFile();
        table.newAppend().appendFile(dataFile).commit();

        try (CloseableIterable<Record> result = IcebergGenerics.read(table).build()) {
            List<Record> records = StreamSupport.stream(result.spliterator(), false).toList();
            assertThat(records).hasSize(1);
            Record readBack = records.get(0);
            assertThat(readBack.getField("record_id")).isEqualTo("rec-1");
            assertThat(readBack.getField("strike_label")).isEqualTo("ATM");
            assertThat(readBack.getField("close")).isEqualTo(new BigDecimal("105.0000"));
            assertThat(readBack.getField("actual_strike")).isEqualTo(new BigDecimal("22000.0000"));
            // Not-requested fields must round-trip as genuinely null, never zero/defaulted.
            assertThat(readBack.getField("open")).isNull();
            assertThat(readBack.getField("volume")).isNull();
            assertThat(readBack.getField("underlying_spot")).isNull();
            assertThat(readBack.getField("implied_volatility")).isNull();
        }

        assertThat(table.currentSnapshot()).isNotNull();
        assertThat(table.currentSnapshot().allManifests(table.io())).isNotEmpty();
    }
}
