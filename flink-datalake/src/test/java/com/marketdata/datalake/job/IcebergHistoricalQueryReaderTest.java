package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.iceberg.IcebergRowDeltaWriter;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies {@link IcebergHistoricalQueryReader#query} against a real (H2/JdbcCatalog-backed,
 * Docker-free) Iceberg table: scan narrowing, in-memory bucket/provider filtering,
 * snapshot-pinning (the "revision-specific queries must not silently read latest data"
 * requirement), max-row truncation, and deterministic ascending output ordering.
 */
class IcebergHistoricalQueryReaderTest {

    @TempDir
    Path tempDir;

    private Table bootstrapTable() {
        String jdbcUrl = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=FALSE";
        IcebergBootstrapConfig icebergConfig =
                new IcebergBootstrapConfig(jdbcUrl, "sa", "", tempDir.toUri().toString(), null, null, null);
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        hadoopConf.set("fs.file.impl", WindowsSafeLocalFileSystem.class.getName());

        JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig, hadoopConf);
        return IcebergCatalogBootstrap.bootstrapTable(catalog);
    }

    private static Record row(Schema schema, String canonicalInstrumentId, String provider,
                               OffsetDateTime bucketStart, BigDecimal closeRaw, long volume) {
        BigDecimal close = closeRaw.setScale(4);
        Record record = GenericRecord.create(schema);
        record.setField("record_id", UUID.randomUUID().toString());
        record.setField("canonical_instrument_id", canonicalInstrumentId);
        record.setField("provider", provider);
        record.setField("provider_instrument_token", 123L);
        record.setField("exchange", "NSE");
        record.setField("segment", "EQ");
        record.setField("trading_symbol", "RELIANCE");
        record.setField("candle_interval", "1m");
        record.setField("bucket_start_time", bucketStart);
        record.setField("bucket_end_time", bucketStart.plusMinutes(1));
        record.setField("open", close);
        record.setField("high", close);
        record.setField("low", close);
        record.setField("close", close);
        record.setField("volume", volume);
        record.setField("open_interest", 10L);
        record.setField("source_job_id", UUID.randomUUID().toString());
        record.setField("source_chunk_id", UUID.randomUUID().toString());
        record.setField("ingested_at", bucketStart);
        record.setField("schema_version", 2);
        record.setField("archive_sequence", 0);
        return record;
    }

    @Test
    void filtersByInstrumentIntervalAndTimeRangeAndSortsAscending() {
        Table table = bootstrapTable();
        OffsetDateTime base = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC);
        List<Record> rows = new ArrayList<>();
        rows.add(row(table.schema(), "CANON-1", "KITE", base.plusMinutes(2), new BigDecimal("102"), 20L));
        rows.add(row(table.schema(), "CANON-1", "KITE", base, new BigDecimal("100"), 10L));
        rows.add(row(table.schema(), "CANON-1", "KITE", base.plusMinutes(1), new BigDecimal("101"), 15L));
        rows.add(row(table.schema(), "CANON-1", "KITE", base.plusMinutes(10), new BigDecimal("999"), 1L)); // out of range
        rows.add(row(table.schema(), "CANON-2", "KITE", base, new BigDecimal("1"), 1L)); // other instrument
        IcebergRowDeltaWriter.replace(table, rows);
        table.refresh();

        IcebergHistoricalQueryReader.QuerySpec spec = new IcebergHistoricalQueryReader.QuerySpec(
                "CANON-1", "1m", base.toInstant(), base.toInstant().plusSeconds(180), null, null, 5000);
        IcebergHistoricalQueryReader.QueryOutcome outcome = IcebergHistoricalQueryReader.query(table, spec);

        assertThat(outcome.truncated()).isFalse();
        assertThat(outcome.resolvedSnapshotId()).isEqualTo(table.currentSnapshot().snapshotId());
        assertThat(outcome.rows()).hasSize(3);
        assertThat(outcome.rows().get(0).close()).isEqualByComparingTo("100");
        assertThat(outcome.rows().get(1).close()).isEqualByComparingTo("101");
        assertThat(outcome.rows().get(2).close()).isEqualByComparingTo("102");
    }

    @Test
    void truncatesWhenMaxRowsExceeded() {
        Table table = bootstrapTable();
        OffsetDateTime base = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC);
        List<Record> rows = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            rows.add(row(table.schema(), "CANON-1", "KITE", base.plusMinutes(i), new BigDecimal(100 + i), 10L));
        }
        IcebergRowDeltaWriter.replace(table, rows);
        table.refresh();

        IcebergHistoricalQueryReader.QuerySpec spec = new IcebergHistoricalQueryReader.QuerySpec(
                "CANON-1", "1m", base.toInstant(), base.toInstant().plusSeconds(600), null, null, 3);
        IcebergHistoricalQueryReader.QueryOutcome outcome = IcebergHistoricalQueryReader.query(table, spec);

        assertThat(outcome.truncated()).isTrue();
        assertThat(outcome.rows()).hasSize(3);
    }

    @Test
    void pinsToExplicitSnapshotIdIgnoringLaterWrites() {
        Table table = bootstrapTable();
        OffsetDateTime base = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC);
        IcebergRowDeltaWriter.replace(table, List.of(
                row(table.schema(), "CANON-1", "KITE", base, new BigDecimal("100"), 10L)));
        table.refresh();
        long firstSnapshotId = table.currentSnapshot().snapshotId();

        IcebergRowDeltaWriter.replace(table, List.of(
                row(table.schema(), "CANON-1", "KITE", base.plusMinutes(1), new BigDecimal("200"), 20L)));
        table.refresh();

        IcebergHistoricalQueryReader.QuerySpec pinnedSpec = new IcebergHistoricalQueryReader.QuerySpec(
                "CANON-1", "1m", base.toInstant(), base.toInstant().plusSeconds(600), null, firstSnapshotId, 5000);
        IcebergHistoricalQueryReader.QueryOutcome pinnedOutcome = IcebergHistoricalQueryReader.query(table, pinnedSpec);

        assertThat(pinnedOutcome.resolvedSnapshotId()).isEqualTo(firstSnapshotId);
        assertThat(pinnedOutcome.rows()).hasSize(1);
        assertThat(pinnedOutcome.rows().get(0).close()).isEqualByComparingTo("100");
    }

    @Test
    void returnsEmptyWhenNoRowsMatch() {
        Table table = bootstrapTable();
        IcebergHistoricalQueryReader.QuerySpec spec = new IcebergHistoricalQueryReader.QuerySpec(
                "CANON-404", "1m", Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"),
                null, null, 5000);
        IcebergHistoricalQueryReader.QueryOutcome outcome = IcebergHistoricalQueryReader.query(table, spec);

        assertThat(outcome.rows()).isEmpty();
        assertThat(outcome.truncated()).isFalse();
        assertThat(outcome.resolvedSnapshotId()).isNull();
    }

    @Test
    void querySpecParsesFromEnvVars() {
        java.util.Map<String, String> env = java.util.Map.of(
                "QUERY_CANONICAL_INSTRUMENT_ID", "CANON-1",
                "QUERY_TIMEFRAME", "5m",
                "QUERY_FROM", "2024-01-02T00:00:00Z",
                "QUERY_TO", "2024-01-03T00:00:00Z",
                "QUERY_SNAPSHOT_ID", "42",
                "QUERY_MAX_ROWS", "10"
        );
        IcebergHistoricalQueryReader.QuerySpec spec = IcebergHistoricalQueryReader.QuerySpec.fromEnv(env);

        assertThat(spec.canonicalInstrumentId()).isEqualTo("CANON-1");
        assertThat(spec.timeframe()).isEqualTo("5m");
        assertThat(spec.snapshotId()).isEqualTo(42L);
        assertThat(spec.maxRows()).isEqualTo(10);
    }

    @Test
    void querySpecDefaultsSnapshotIdWhenLatestOrAbsent() {
        java.util.Map<String, String> env = new java.util.HashMap<>();
        env.put("QUERY_CANONICAL_INSTRUMENT_ID", "CANON-1");
        env.put("QUERY_TIMEFRAME", "1m");
        env.put("QUERY_FROM", "2024-01-02T00:00:00Z");
        env.put("QUERY_TO", "2024-01-03T00:00:00Z");
        env.put("QUERY_SNAPSHOT_ID", "LATEST");

        IcebergHistoricalQueryReader.QuerySpec spec = IcebergHistoricalQueryReader.QuerySpec.fromEnv(env);
        assertThat(spec.snapshotId()).isNull();
        assertThat(spec.maxRows()).isEqualTo(5000);
    }
}
