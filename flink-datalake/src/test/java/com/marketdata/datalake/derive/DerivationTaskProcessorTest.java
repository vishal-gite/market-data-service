package com.marketdata.datalake.derive;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.testsupport.WindowsSafeLocalFileSystem;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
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
 * End-to-end test of {@link DerivationTaskProcessor} against a real (H2/JdbcCatalog
 * backed, Docker-free) Iceberg table: bounded scan of 1-minute rows -> rem-4.3
 * authoritative selection -> {@link SessionAwareTimeframeDerivationEngine} -> atomic
 * write-back, proving Batch 5.2's derivation job core is genuinely correct rather
 * than merely compiling.
 */
class DerivationTaskProcessorTest {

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

    private static Record oneMinuteRow(
            Schema schema, String canonicalInstrumentId, String provider, OffsetDateTime bucketStart,
            BigDecimal open, BigDecimal high, BigDecimal low, BigDecimal close, long volume,
            Long openInterest, int archiveSequence
    ) {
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
        record.setField("open", open);
        record.setField("high", high);
        record.setField("low", low);
        record.setField("close", close);
        record.setField("volume", volume);
        record.setField("open_interest", openInterest);
        record.setField("source_job_id", UUID.randomUUID().toString());
        record.setField("source_chunk_id", UUID.randomUUID().toString());
        record.setField("ingested_at", bucketStart);
        record.setField("schema_version", 2);
        record.setField("archive_sequence", archiveSequence);
        return record;
    }

    private static List<Record> scanInterval(Table table, String interval) throws Exception {
        List<Record> results = new ArrayList<>();
        try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
            for (Record record : records) {
                if (interval.equals(record.getField("candle_interval"))) {
                    results.add(record);
                }
            }
        }
        return results;
    }

    @Test
    void derivesFullFiveMinuteBucketFromFiveOneMinuteRows() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime sessionStartOdt = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC);
        List<Record> oneMinRows = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            OffsetDateTime bucket = sessionStartOdt.plusMinutes(i);
            oneMinRows.add(oneMinuteRow(table.schema(), "CANON-1", "KITE", bucket,
                    new BigDecimal("100.0000"), new BigDecimal("105.0000"), new BigDecimal("99.0000"),
                    new BigDecimal("102.0000"), 100L, 500L, 0));
        }
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, oneMinRows);
        table.refresh();

        Instant sessionStart = sessionStartOdt.toInstant();
        Instant sessionEnd = sessionStart.plus(java.time.Duration.ofHours(6).plusMinutes(15));
        DerivationTaskSpec task = new DerivationTaskSpec(
                "CANON-1", "KITE", "2024-01-02", sessionStart, sessionEnd, List.of("5m"));

        DerivationTaskProcessor processor = new DerivationTaskProcessor();
        DerivationTaskResult result = processor.process(table, task);

        assertThat(!result.isFailure()).isTrue();
        assertThat(result.isSkippedAlreadyCommitted()).isFalse();
        assertThat(result.getProducedCandleCount()).isEqualTo(1);
        assertThat(result.getPartialCandleCount()).isEqualTo(0);

        table.refresh();
        List<Record> fiveMinRows = scanInterval(table, "5m");
        assertThat(fiveMinRows).hasSize(1);
        Record fiveMin = fiveMinRows.get(0);
        assertThat(fiveMin.getField("open")).isEqualTo(new BigDecimal("100.0000"));
        assertThat(fiveMin.getField("high")).isEqualTo(new BigDecimal("105.0000"));
        assertThat(fiveMin.getField("low")).isEqualTo(new BigDecimal("99.0000"));
        assertThat(fiveMin.getField("close")).isEqualTo(new BigDecimal("102.0000"));
        assertThat(fiveMin.getField("volume")).isEqualTo(500L);
        assertThat(fiveMin.getField("open_interest")).isEqualTo(500L);
    }

    @Test
    void reRunningSameOperationIdIsIdempotentNoOp() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime sessionStartOdt = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC);
        List<Record> oneMinRows = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            OffsetDateTime bucket = sessionStartOdt.plusMinutes(i);
            oneMinRows.add(oneMinuteRow(table.schema(), "CANON-1", "KITE", bucket,
                    new BigDecimal("100.0000"), new BigDecimal("105.0000"), new BigDecimal("99.0000"),
                    new BigDecimal("102.0000"), 100L, 500L, 0));
        }
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, oneMinRows);
        table.refresh();

        Instant sessionStart = sessionStartOdt.toInstant();
        Instant sessionEnd = sessionStart.plus(java.time.Duration.ofHours(6).plusMinutes(15));
        DerivationTaskSpec task = new DerivationTaskSpec(
                "CANON-1", "KITE", "2024-01-02", sessionStart, sessionEnd, List.of("5m"));

        DerivationTaskProcessor processor = new DerivationTaskProcessor();
        DerivationTaskResult first = processor.process(table, task);
        assertThat(first.isSkippedAlreadyCommitted()).isFalse();
        table.refresh();
        long snapshotAfterFirst = table.currentSnapshot().snapshotId();

        DerivationTaskResult second = processor.process(table, task);
        assertThat(!second.isFailure()).isTrue();
        assertThat(second.isSkippedAlreadyCommitted()).isTrue();

        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotAfterFirst);
    }

    @Test
    void authoritativeCorrectionIsUsedOverStaleDuplicateBeforeDerivation() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime sessionStartOdt = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC);

        // Minute 0 has a stale original (archive_sequence=0) and a corrected row
        // (archive_sequence=1) both present in the scan window; minutes 1-4 are plain.
        List<Record> oneMinRows = new ArrayList<>();
        oneMinRows.add(oneMinuteRow(table.schema(), "CANON-1", "KITE", sessionStartOdt,
                new BigDecimal("100.0000"), new BigDecimal("101.0000"), new BigDecimal("99.0000"),
                new BigDecimal("100.5000"), 50L, 500L, 0));
        for (int i = 1; i < 5; i++) {
            OffsetDateTime bucket = sessionStartOdt.plusMinutes(i);
            oneMinRows.add(oneMinuteRow(table.schema(), "CANON-1", "KITE", bucket,
                    new BigDecimal("100.0000"), new BigDecimal("105.0000"), new BigDecimal("99.0000"),
                    new BigDecimal("102.0000"), 100L, 500L, 0));
        }
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, oneMinRows);
        table.refresh();

        // Now append a corrected minute-0 row with a higher archive_sequence (same key).
        Record correctedMinuteZero = oneMinuteRow(table.schema(), "CANON-1", "KITE", sessionStartOdt,
                new BigDecimal("100.0000"), new BigDecimal("200.0000"), new BigDecimal("99.0000"),
                new BigDecimal("150.0000"), 999L, 500L, 1);
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, List.of(correctedMinuteZero));
        table.refresh();

        Instant sessionStart = sessionStartOdt.toInstant();
        Instant sessionEnd = sessionStart.plus(java.time.Duration.ofHours(6).plusMinutes(15));
        DerivationTaskSpec task = new DerivationTaskSpec(
                "CANON-1", "KITE", "2024-01-02", sessionStart, sessionEnd, List.of("5m"));

        DerivationTaskResult result = new DerivationTaskProcessor().process(table, task);
        assertThat(!result.isFailure()).isTrue();

        table.refresh();
        List<Record> fiveMinRows = scanInterval(table, "5m");
        assertThat(fiveMinRows).hasSize(1);
        Record fiveMin = fiveMinRows.get(0);
        // High must reflect the corrected (200.00), not the stale (101.00) minute-0 row.
        assertThat(fiveMin.getField("high")).isEqualTo(new BigDecimal("200.0000"));
        assertThat(fiveMin.getField("volume")).isEqualTo(999L + 400L);
    }

    @Test
    void emptySessionWindowProducesZeroCandlesAndDoesNotCommit() throws Exception {
        Table table = bootstrapTable();
        Instant sessionStart = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC).toInstant();
        Instant sessionEnd = sessionStart.plus(java.time.Duration.ofHours(6).plusMinutes(15));
        DerivationTaskSpec task = new DerivationTaskSpec(
                "CANON-NO-DATA", "KITE", "2024-01-02", sessionStart, sessionEnd, List.of("5m"));

        DerivationTaskResult result = new DerivationTaskProcessor().process(table, task);

        assertThat(!result.isFailure()).isTrue();
        assertThat(result.getProducedCandleCount()).isEqualTo(0);
        assertThat(table.currentSnapshot()).isNull();
    }

    @Test
    void pinnedSnapshotIgnoresRowsCommittedAfterTheSnapshot() throws Exception {
        Table table = bootstrapTable();
        OffsetDateTime sessionStartOdt = OffsetDateTime.of(2024, 1, 2, 3, 45, 0, 0, ZoneOffset.UTC);
        List<Record> firstFourMinutes = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            OffsetDateTime bucket = sessionStartOdt.plusMinutes(i);
            firstFourMinutes.add(oneMinuteRow(table.schema(), "CANON-1", "KITE", bucket,
                    new BigDecimal("100.0000"), new BigDecimal("105.0000"), new BigDecimal("99.0000"),
                    new BigDecimal("102.0000"), 100L, 500L, 0));
        }
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, firstFourMinutes);
        table.refresh();
        long pinnedSnapshotId = table.currentSnapshot().snapshotId();

        // A 5th minute arrives in a later snapshot, after the pin.
        Record fifthMinute = oneMinuteRow(table.schema(), "CANON-1", "KITE", sessionStartOdt.plusMinutes(4),
                new BigDecimal("100.0000"), new BigDecimal("105.0000"), new BigDecimal("99.0000"),
                new BigDecimal("102.0000"), 100L, 500L, 0);
        com.marketdata.datalake.iceberg.IcebergRowDeltaWriter.replace(table, List.of(fifthMinute));
        table.refresh();

        Instant sessionStart = sessionStartOdt.toInstant();
        Instant sessionEnd = sessionStart.plus(java.time.Duration.ofHours(6).plusMinutes(15));
        DerivationTaskSpec task = new DerivationTaskSpec(
                "CANON-1", "KITE", "2024-01-02", sessionStart, sessionEnd, List.of("5m"));

        DerivationTaskResult result = new DerivationTaskProcessor().process(table, task, pinnedSnapshotId);
        assertThat(!result.isFailure()).isTrue();
        // Only 4 of 5 minutes visible at the pinned snapshot -> partial bucket, not full.
        assertThat(result.getPartialCandleCount()).isEqualTo(1);
        assertThat(result.getProducedCandleCount()).isEqualTo(1);
    }
}
