package com.marketdata.datalake.job;

import org.apache.iceberg.Files;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies {@link ParquetExportWriter#writeParquet} (the bounded-memory streaming Parquet
 * write step of Batch 5.6's export subprocess) and its small self-contained env-parsing helpers,
 * without needing a running Garage/S3 endpoint (upload/presign are exercised separately via the
 * Spring-side {@code ParquetExportClient} integration, since a mocked S3 here would only prove
 * the AWS SDK call shape, not this module's own logic).
 */
class ParquetExportWriterTest {

    @TempDir
    Path tempDir;

    @Test
    void writesAndReadsBackAllRowsWithCorrectValues() throws IOException {
        List<IcebergHistoricalQueryReader.QueryRow> rows = List.of(
                new IcebergHistoricalQueryReader.QueryRow(
                        1000L, 61000L, bd("100.1234"), bd("101"), bd("99.5"), bd("100.5"),
                        150L, 10L, "KITE", "1m"),
                new IcebergHistoricalQueryReader.QueryRow(
                        61000L, 121000L, bd("100.5"), bd("102"), bd("100"), bd("101.25"),
                        200L, null, "KITE", "1m")
        );

        Path parquetFile = ParquetExportWriter.writeParquet(rows, "CANON-1");
        try {
            assertThat(java.nio.file.Files.exists(parquetFile)).isTrue();
            assertThat(java.nio.file.Files.size(parquetFile)).isGreaterThan(0);

            List<Record> readBack = readAll(parquetFile);
            assertThat(readBack).hasSize(2);
            assertThat(readBack.get(0).getField("canonical_instrument_id")).isEqualTo("CANON-1");
            assertThat(readBack.get(0).getField("bucket_start_time")).isEqualTo(1000L);
            assertThat((BigDecimal) readBack.get(0).getField("close")).isEqualByComparingTo("100.5");
            assertThat(readBack.get(0).getField("open_interest")).isEqualTo(10L);
            assertThat(readBack.get(1).getField("open_interest")).isNull();
        } finally {
            java.nio.file.Files.deleteIfExists(parquetFile);
        }
    }

    @Test
    void producesNoPhysicalFileForZeroRows() throws IOException {
        // Iceberg's Parquet FileAppender lazily opens the underlying file writer only on the
        // first row write, so a zero-row export genuinely never materializes a file on disk --
        // callers (ParquetExportWriter.main) must special-case this rather than attempt to
        // upload/read back a nonexistent file. Documented here since it is easy to assume
        // otherwise.
        Path parquetFile = ParquetExportWriter.writeParquet(List.of(), "CANON-404");
        assertThat(java.nio.file.Files.exists(parquetFile)).isFalse();
    }

    @Test
    void exportSpecParsesFromEnvVarsWithDefaultExpiry() {
        java.util.Map<String, String> env = java.util.Map.of(
                "EXPORT_S3_BUCKET", "market-data-lake",
                "EXPORT_S3_KEY", "exports/export-1.parquet"
        );
        ParquetExportWriter.ExportSpec spec = ParquetExportWriter.ExportSpec.fromEnv(env);

        assertThat(spec.bucket()).isEqualTo("market-data-lake");
        assertThat(spec.objectKey()).isEqualTo("exports/export-1.parquet");
        assertThat(spec.presignExpiryMinutes()).isEqualTo(60);
    }

    @Test
    void exportSpecHonorsExplicitExpiry() {
        java.util.Map<String, String> env = java.util.Map.of(
                "EXPORT_S3_BUCKET", "market-data-lake",
                "EXPORT_S3_KEY", "exports/export-1.parquet",
                "EXPORT_PRESIGN_EXPIRY_MINUTES", "15"
        );
        ParquetExportWriter.ExportSpec spec = ParquetExportWriter.ExportSpec.fromEnv(env);

        assertThat(spec.presignExpiryMinutes()).isEqualTo(15);
    }

    @Test
    void exportSpecRejectsMissingRequiredFields() {
        java.util.Map<String, String> env = java.util.Map.of("EXPORT_S3_BUCKET", "market-data-lake");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> ParquetExportWriter.ExportSpec.fromEnv(env))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("EXPORT_S3_KEY");
    }

    private static BigDecimal bd(String value) {
        return new BigDecimal(value).setScale(4);
    }

    private static List<Record> readAll(Path parquetFile) throws IOException {
        InputFile inputFile = Files.localInput(parquetFile.toFile());
        List<Record> result = new ArrayList<>();
        try (CloseableIterable<Record> reader = Parquet.read(inputFile)
                .project(ParquetExportWriter.EXPORT_SCHEMA)
                .createReaderFunc(messageType -> GenericParquetReaders.buildReader(
                        ParquetExportWriter.EXPORT_SCHEMA, messageType))
                .build()) {
            for (Record record : reader) {
                GenericRecord copy = GenericRecord.create(ParquetExportWriter.EXPORT_SCHEMA);
                for (org.apache.iceberg.types.Types.NestedField field : ParquetExportWriter.EXPORT_SCHEMA.columns()) {
                    copy.setField(field.name(), record.getField(field.name()));
                }
                result.add(copy);
            }
        }
        return result;
    }
}
