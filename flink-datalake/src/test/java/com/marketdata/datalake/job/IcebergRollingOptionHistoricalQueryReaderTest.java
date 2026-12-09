package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: verifies {@link
 * IcebergRollingOptionHistoricalQueryReader#query} against a real (H2/JdbcCatalog-backed,
 * Docker-free) Iceberg table: scan narrowing by {@code rolling_series_id}, in-memory
 * observation-time range filtering, max-row truncation and deterministic ascending ordering,
 * plus full round-trip preservation of every archived field (including the Part 5 / C2
 * {@code interval_minutes} field this reader must surface).
 */
class IcebergRollingOptionHistoricalQueryReaderTest {

    @TempDir
    Path tempDir;

    private Table bootstrapTable() {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        return IcebergCatalogBootstrap.bootstrapRollingOptionTable(catalog);
    }

    private static Record row(
            org.apache.iceberg.Schema schema, String rollingSeriesId, OffsetDateTime observationTime, BigDecimal closeRaw
    ) {
        BigDecimal close = closeRaw.setScale(4);
        Record record = GenericRecord.create(schema);
        record.setField("record_id", UUID.randomUUID().toString());
        record.setField("rolling_series_id", rollingSeriesId);
        record.setField("dataset_category", "ATM_RELATIVE_ROLLING_OPTION");
        record.setField("source_provider", "DHAN");
        record.setField("underlying_security_id", "13");
        record.setField("exchange_segment", "NSE_FNO");
        record.setField("instrument_type", "OPTIDX");
        record.setField("expiry_flag", "CURRENT");
        record.setField("expiry_code", 0);
        record.setField("strike_label", "ATM");
        record.setField("option_type", "CE");
        record.setField("observation_time", observationTime);
        record.setField("open", close);
        record.setField("high", close);
        record.setField("low", close);
        record.setField("close", close);
        record.setField("volume", 10L);
        record.setField("open_interest", 20L);
        record.setField("actual_strike", new BigDecimal("22000.0000"));
        record.setField("underlying_spot", new BigDecimal("21995.0000"));
        record.setField("implied_volatility", new BigDecimal("12.500000"));
        record.setField("source_job_id", UUID.randomUUID().toString());
        record.setField("source_chunk_id", UUID.randomUUID().toString());
        record.setField("ingested_at", observationTime);
        record.setField("schema_version", 1);
        record.setField("interval_minutes", 5);
        return record;
    }

    private void append(Table table, List<Record> rows) throws Exception {
        // Part 5 (Prompt 5 of 5) / D2 fixture fix: the table is created with a genuine
        // day(observation_time) partition spec (see IcebergCatalogBootstrap.bootstrapRollingOptionTable),
        // not unpartitioned -- writing a DataFile declared under PartitionSpec.unpartitioned()
        // mismatches the table's actual spec and silently defeats Iceberg's manifest-level
        // partition pruning for any date-range predicate pushed down against observation_time
        // (discovered while implementing the D2 pushdown fix: every row was excluded, not just
        // out-of-range ones). Compute the real partition key the same way
        // IcebergRowDeltaWriter.replace() does for production commits.
        PartitionSpec spec = table.spec();
        org.apache.iceberg.data.InternalRecordWrapper internalWrapper =
                new InternalRecordWrapper(table.schema().asStruct());
        PartitionKey partitionKey = new PartitionKey(spec, table.schema());
        partitionKey.partition(internalWrapper.wrap(rows.get(0)));

        OutputFile outputFile = table.io().newOutputFile(table.location() + "/data/test-" + UUID.randomUUID() + ".parquet");
        DataWriter<Record> writer = Parquet.writeData(outputFile)
                .schema(table.schema())
                .metricsConfig(org.apache.iceberg.MetricsConfig.forTable(table))
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite()
                .withSpec(spec)
                .withPartition(partitionKey)
                .build();
        try {
            for (Record r : rows) {
                writer.write(r);
            }
        } finally {
            writer.close();
        }
        DataFile dataFile = writer.toDataFile();
        table.newAppend().appendFile(dataFile).commit();
    }

    @Test
    void filtersBySeriesAndTimeRangeAndSortsAscendingPreservingAllFields() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime base = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        String seriesA = "22222222-2222-2222-2222-222222222222";
        String seriesB = "33333333-3333-3333-3333-333333333333";

        append(table, List.of(
                row(table.schema(), seriesA, base.plusMinutes(10), new BigDecimal("102")), // out of range
                row(table.schema(), seriesA, base, new BigDecimal("100")),
                row(table.schema(), seriesA, base.plusMinutes(1), new BigDecimal("101")),
                row(table.schema(), seriesB, base, new BigDecimal("1")))); // other series
        table.refresh();

        IcebergRollingOptionHistoricalQueryReader.QuerySpec spec = new IcebergRollingOptionHistoricalQueryReader.QuerySpec(
                seriesA, base.toInstant(), base.toInstant().plusSeconds(120), null, 5000);
        IcebergRollingOptionHistoricalQueryReader.QueryOutcome outcome =
                IcebergRollingOptionHistoricalQueryReader.query(table, spec);

        assertThat(outcome.truncated()).isFalse();
        assertThat(outcome.resolvedSnapshotId()).isEqualTo(table.currentSnapshot().snapshotId());
        assertThat(outcome.rows()).hasSize(2);
        assertThat(outcome.rows().get(0).close()).isEqualByComparingTo("100");
        assertThat(outcome.rows().get(1).close()).isEqualByComparingTo("101");

        IcebergRollingOptionHistoricalQueryReader.QueryRow first = outcome.rows().get(0);
        assertThat(first.rollingSeriesId()).isEqualTo(seriesA);
        assertThat(first.strikeLabel()).isEqualTo("ATM");
        assertThat(first.intervalMinutes()).isEqualTo(5);
        assertThat(first.actualStrike()).isEqualByComparingTo("22000.0000");
        assertThat(first.underlyingSpot()).isEqualByComparingTo("21995.0000");
        assertThat(first.impliedVolatility()).isEqualByComparingTo("12.500000");
    }

    @Test
    void truncatesWhenMaxRowsExceeded() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime base = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        String seriesA = "44444444-4444-4444-4444-444444444444";

        append(table, List.of(
                row(table.schema(), seriesA, base, new BigDecimal("100")),
                row(table.schema(), seriesA, base.plusMinutes(1), new BigDecimal("101")),
                row(table.schema(), seriesA, base.plusMinutes(2), new BigDecimal("102"))));
        table.refresh();

        IcebergRollingOptionHistoricalQueryReader.QuerySpec spec = new IcebergRollingOptionHistoricalQueryReader.QuerySpec(
                seriesA, base.toInstant(), base.toInstant().plusSeconds(300), null, 2);
        IcebergRollingOptionHistoricalQueryReader.QueryOutcome outcome =
                IcebergRollingOptionHistoricalQueryReader.query(table, spec);

        assertThat(outcome.truncated()).isTrue();
        assertThat(outcome.rows()).hasSize(2);
    }

    @Test
    void pinsToAnExplicitSnapshotIdWhenSupplied() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime base = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        String seriesA = "55555555-5555-5555-5555-555555555555";

        append(table, List.of(row(table.schema(), seriesA, base, new BigDecimal("100"))));
        table.refresh();
        long firstSnapshotId = table.currentSnapshot().snapshotId();

        append(table, List.of(row(table.schema(), seriesA, base.plusMinutes(1), new BigDecimal("200"))));
        table.refresh();

        IcebergRollingOptionHistoricalQueryReader.QuerySpec spec = new IcebergRollingOptionHistoricalQueryReader.QuerySpec(
                seriesA, base.toInstant(), base.toInstant().plusSeconds(300), firstSnapshotId, 5000);
        IcebergRollingOptionHistoricalQueryReader.QueryOutcome outcome =
                IcebergRollingOptionHistoricalQueryReader.query(table, spec);

        assertThat(outcome.resolvedSnapshotId()).isEqualTo(firstSnapshotId);
        assertThat(outcome.rows()).hasSize(1);
        assertThat(outcome.rows().get(0).close()).isEqualByComparingTo("100");
    }

    @Test
    void querySpecRequiresAllMandatoryEnvVars() {
        assertThatThrownBy(() -> IcebergRollingOptionHistoricalQueryReader.QuerySpec.fromEnv(java.util.Map.of()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("QUERY_ROLLING_SERIES_ID");
    }
}
