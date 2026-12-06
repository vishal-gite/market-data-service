package com.marketdata.historical.query;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergHistoricalQueryClientTest {

    @Test
    void parsesRowsAndSummaryLines() {
        String stdout = "ROW|1704153600000|1704153660000|100.0000|105.0000|99.0000|102.0000|500|250|KITE|1m\n"
                + "ROW|1704153660000|1704153720000|102.0000|103.0000|101.0000|101.5000|300||KITE|1m\n"
                + "COUNT=2\n"
                + "TRUNCATED=false\n"
                + "SNAPSHOT_ID=42\n";

        HistoricalCandleQueryOutcome outcome = IcebergHistoricalQueryClient.parse(stdout);

        assertThat(outcome.rows()).hasSize(2);
        assertThat(outcome.rows().get(0).volume()).isEqualTo(500L);
        assertThat(outcome.rows().get(0).openInterest()).isEqualTo(250L);
        assertThat(outcome.rows().get(1).openInterest()).isNull();
        assertThat(outcome.truncated()).isFalse();
        assertThat(outcome.resolvedSnapshotId()).isEqualTo(42L);
    }

    @Test
    void parsesNoneSnapshotAsNull() {
        String stdout = "COUNT=0\nTRUNCATED=false\nSNAPSHOT_ID=NONE\n";
        HistoricalCandleQueryOutcome outcome = IcebergHistoricalQueryClient.parse(stdout);
        assertThat(outcome.rows()).isEmpty();
        assertThat(outcome.resolvedSnapshotId()).isNull();
    }

    @Test
    void throwsOnMalformedRowLine() {
        String stdout = "ROW|not|enough|fields\nCOUNT=0\nTRUNCATED=false\nSNAPSHOT_ID=NONE\n";
        assertThatThrownBy(() -> IcebergHistoricalQueryClient.parse(stdout))
                .isInstanceOf(IcebergQueryFailedException.class);
    }

    @Test
    void queryThrowsWhenJarMissing() {
        IcebergHistoricalQueryClient client = new IcebergHistoricalQueryClient("nonexistent-path/no-such.jar", 5);
        assertThatThrownBy(() -> client.query(
                "CANON-1", "1m", java.time.Instant.parse("2024-01-01T00:00:00Z"),
                java.time.Instant.parse("2024-01-02T00:00:00Z"), null, 100))
                .isInstanceOf(IcebergQueryFailedException.class);
    }
}
