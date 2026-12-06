package com.marketdata.historical.export;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ParquetExportClientTest {

    @Test
    void parsesCompleteExportSummary() {
        String stdout = "EXPORT_KEY=exports/job-1.parquet\n"
                + "EXPORT_ROW_COUNT=1500\n"
                + "EXPORT_SIZE_BYTES=20480\n"
                + "EXPORT_TRUNCATED=true\n"
                + "EXPORT_SNAPSHOT_ID=777\n"
                + "EXPORT_PRESIGNED_URL=https://garage.local/market-data-lake/exports/job-1.parquet?sig=abc\n";

        ParquetExportOutcome outcome = ParquetExportClient.parse(stdout);

        assertThat(outcome.objectKey()).isEqualTo("exports/job-1.parquet");
        assertThat(outcome.rowCount()).isEqualTo(1500L);
        assertThat(outcome.sizeBytes()).isEqualTo(20480L);
        assertThat(outcome.truncated()).isTrue();
        assertThat(outcome.resolvedSnapshotId()).isEqualTo(777L);
        assertThat(outcome.presignedUrl()).contains("sig=abc");
    }

    @Test
    void parsesEmptyResultAsNullKeyAndUrl() {
        String stdout = "EXPORT_KEY=NONE\n"
                + "EXPORT_ROW_COUNT=0\n"
                + "EXPORT_SIZE_BYTES=0\n"
                + "EXPORT_TRUNCATED=false\n"
                + "EXPORT_SNAPSHOT_ID=NONE\n"
                + "EXPORT_PRESIGNED_URL=NONE\n";

        ParquetExportOutcome outcome = ParquetExportClient.parse(stdout);

        assertThat(outcome.objectKey()).isNull();
        assertThat(outcome.rowCount()).isZero();
        assertThat(outcome.resolvedSnapshotId()).isNull();
        assertThat(outcome.presignedUrl()).isNull();
    }

    @Test
    void exportThrowsWhenJarMissing() {
        ParquetExportClient client = new ParquetExportClient(
                "nonexistent-path/no-such.jar", 5, "market-data-lake", 60);
        assertThatThrownBy(() -> client.export(
                "CANON-1", "1m", java.time.Instant.parse("2024-01-01T00:00:00Z"),
                java.time.Instant.parse("2024-01-02T00:00:00Z"), null, 1000, "exports/x.parquet"))
                .isInstanceOf(ParquetExportFailedException.class);
    }
}
