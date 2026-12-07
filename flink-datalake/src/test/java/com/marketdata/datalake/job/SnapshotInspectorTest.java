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
        return row(table, canonicalInstrumentId, UUID.randomUUID().toString(), 0,
                OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC));
    }

    private static Record row(Table table, String canonicalInstrumentId, String sourceJobId, int archiveSequence,
            OffsetDateTime bucketStart) {
        Record row = GenericRecord.create(table.schema());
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
        row.setField("source_job_id", sourceJobId);
        row.setField("source_chunk_id", UUID.randomUUID().toString());
        row.setField("ingested_at", bucketStart);
        row.setField("schema_version", 2);
        row.setField("archive_sequence", archiveSequence);
        return row;
    }

    @Test
    void isJobCommittedReturnsFalseForARowSupersededByAnEqualityDelete() throws Exception {
        // R1.01: a stale row whose equality key (instrument/interval/bucket) was later
        // overwritten by a newer correction is removed via an Iceberg equality delete, not a
        // file rewrite -- the old data file physically still exists in the table's file set.
        // The old planFiles()-based check would see that file as a scan candidate and wrongly
        // report JOB_COMMITTED=true for the superseded job id; the fixed row-level read must
        // correctly report false since the row is no longer visible.
        Table table = bootstrapTable();
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table,
                List.of(row(table, "CANON-1", "JOB-OLD", 0, bucketStart)), "op-old");
        table.refresh();

        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table,
                List.of(row(table, "CANON-1", "JOB-NEW", 1, bucketStart)), "op-new");
        table.refresh();

        assertThat(SnapshotInspector.isJobCommitted(table, "JOB-OLD")).isFalse();
        assertThat(SnapshotInspector.isJobCommitted(table, "JOB-NEW")).isTrue();
    }

    @Test
    void distinctCommittedRowCountCountsUniqueRecordIdsNotDuplicateRows() throws Exception {
        // R1.02: two distinct observations for the same job id must count as 2, not 1 or more
        // via file-level double counting; a logically-superseded (deleted) row must not count.
        Table table = bootstrapTable();
        OffsetDateTime bucketStartA = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);
        OffsetDateTime bucketStartB = bucketStartA.plusMinutes(1);
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table,
                List.of(row(table, "CANON-1", "JOB-A", 0, bucketStartA)), "op-a1");
        table.refresh();
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table,
                List.of(row(table, "CANON-1", "JOB-A", 0, bucketStartB)), "op-a2");
        table.refresh();

        assertThat(SnapshotInspector.distinctCommittedRowCount(table, "JOB-A")).isEqualTo(2L);
        assertThat(SnapshotInspector.distinctCommittedRowCount(table, "JOB-MISSING")).isEqualTo(0L);
    }

    @Test
    void resolveJobSnapshotReturnsNullUntilEveryOperationIdIsVisible() throws Exception {
        // R1.06: must not resolve a "produced snapshot" until every listed task's output is
        // actually visible, and must pin to the correct (latest-by-sequence) snapshot among
        // them rather than an arbitrary later unrelated commit.
        Table table = bootstrapTable();
        Long baseline = SnapshotInspector.currentSnapshotId(table);
        OffsetDateTime bucketStart = OffsetDateTime.of(2024, 1, 2, 9, 15, 0, 0, ZoneOffset.UTC);

        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table,
                List.of(row(table, "CANON-1", "task-op-1", 0, bucketStart)), "task-op-1");
        table.refresh();
        long firstSnapshotId = table.currentSnapshot().snapshotId();

        assertThat(SnapshotInspector.resolveJobSnapshot(table, baseline, List.of("task-op-1", "task-op-2")))
                .isNull();

        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table,
                List.of(row(table, "CANON-2", "task-op-2", 0, bucketStart)), "task-op-2");
        table.refresh();
        long secondSnapshotId = table.currentSnapshot().snapshotId();

        assertThat(SnapshotInspector.resolveJobSnapshot(table, baseline, List.of("task-op-1", "task-op-2")))
                .isEqualTo(secondSnapshotId);
        assertThat(firstSnapshotId).isNotEqualTo(secondSnapshotId);
    }
}
