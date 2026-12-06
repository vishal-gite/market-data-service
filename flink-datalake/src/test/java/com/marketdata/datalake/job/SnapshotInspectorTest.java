package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.jdbc.JdbcCatalog;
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

class SnapshotInspectorTest {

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

    @Test
    void returnsNullForAnEmptyTable() {
        Table table = bootstrapTable();
        assertThat(SnapshotInspector.currentSnapshotId(table)).isNull();
    }

    @Test
    void returnsTheCurrentSnapshotIdAfterACommit() throws Exception {
        Table table = bootstrapTable();
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, List.of(row(table, "CANON-1")));
        table.refresh();

        Long snapshotId = SnapshotInspector.currentSnapshotId(table);
        assertThat(snapshotId).isNotNull();
        assertThat(snapshotId).isEqualTo(table.currentSnapshot().snapshotId());
    }

    @Test
    void resolveLatestBySequenceNumberPicksTheNewerCommitRegardlessOfArgumentOrder() throws Exception {
        // Task 1.5 / KI-09: Iceberg assigns snapshot-id essentially at random, not
        // chronologically, so "latest" must be determined by sequenceNumber(), never by
        // comparing the raw ids. Exercise both argument orderings to prove the result does not
        // depend on array position or numeric id magnitude.
        Table table = bootstrapTable();
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, List.of(row(table, "CANON-1")));
        table.refresh();
        long firstSnapshotId = table.currentSnapshot().snapshotId();

        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, List.of(row(table, "CANON-2")));
        table.refresh();
        long secondSnapshotId = table.currentSnapshot().snapshotId();

        assertThat(SnapshotInspector.resolveLatestBySequenceNumber(table,
                new long[] {firstSnapshotId, secondSnapshotId})).isEqualTo(secondSnapshotId);
        assertThat(SnapshotInspector.resolveLatestBySequenceNumber(table,
                new long[] {secondSnapshotId, firstSnapshotId})).isEqualTo(secondSnapshotId);
    }

    @Test
    void resolveLatestBySequenceNumberReturnsTheSoleCandidateUnchanged() throws Exception {
        Table table = bootstrapTable();
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, List.of(row(table, "CANON-1")));
        table.refresh();
        long snapshotId = table.currentSnapshot().snapshotId();

        assertThat(SnapshotInspector.resolveLatestBySequenceNumber(table, new long[] {snapshotId}))
                .isEqualTo(snapshotId);
    }

    @Test
    void resolveLatestBySequenceNumberFailsFastForAnUnknownCandidateId() throws Exception {
        Table table = bootstrapTable();
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, List.of(row(table, "CANON-1")));
        table.refresh();
        long realSnapshotId = table.currentSnapshot().snapshotId();
        long bogusSnapshotId = realSnapshotId + 999_999L;

        assertThatThrownBy(() -> SnapshotInspector.resolveLatestBySequenceNumber(table,
                new long[] {realSnapshotId, bogusSnapshotId}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(String.valueOf(bogusSnapshotId));
    }

    @Test
    void resolveLatestBySequenceNumberRejectsAnEmptyCandidateList() {
        Table table = bootstrapTable();

        assertThatThrownBy(() -> SnapshotInspector.resolveLatestBySequenceNumber(table, new long[0]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Record row(Table table, String canonicalInstrumentId) {
        Record row = GenericRecord.create(table.schema());
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        row.setField("record_id", UUID.randomUUID().toString());
        row.setField("canonical_instrument_id", canonicalInstrumentId);
        row.setField("provider", "KITE");
        row.setField("provider_instrument_token", 123L);
        row.setField("exchange", "NSE");
        row.setField("segment", "EQ");
        row.setField("trading_symbol", "RELIANCE");
        row.setField("candle_interval", "1m");
        row.setField("bucket_start_time", bucketStart);
        row.setField("bucket_end_time", bucketStart.plusMinutes(1));
        row.setField("open", new BigDecimal("100.0000"));
        row.setField("high", new BigDecimal("100.0000"));
        row.setField("low", new BigDecimal("100.0000"));
        row.setField("close", new BigDecimal("100.0000"));
        row.setField("volume", 1L);
        row.setField("open_interest", null);
        row.setField("source_job_id", UUID.randomUUID().toString());
        row.setField("source_chunk_id", UUID.randomUUID().toString());
        row.setField("ingested_at", bucketStart);
        row.setField("schema_version", 2);
        row.setField("archive_sequence", 0);
        return row;
    }
}
