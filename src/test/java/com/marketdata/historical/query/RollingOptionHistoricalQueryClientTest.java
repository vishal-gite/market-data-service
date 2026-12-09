package com.marketdata.historical.query;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: mirrors {@link IcebergHistoricalQueryClientTest}
 * for the rolling-option line-protocol parser.
 */
class RollingOptionHistoricalQueryClientTest {

    private static final String SAMPLE_ROW = "ROW|rec-1|series-1|ATM_RELATIVE_ROLLING_OPTION|DHAN|13|NSE_FNO|"
            + "OPTIDX|CURRENT|0|ATM|CE|1704153600000|100.0000|105.0000|99.0000|102.0000|500|250|22000.0000|"
            + "21995.0000|12.500000|job-1|chunk-1|1704153600000|1|5";

    @Test
    void parsesRowsAndSummaryLines() {
        String stdout = SAMPLE_ROW + "\n"
                + "COUNT=1\n"
                + "TRUNCATED=false\n"
                + "SNAPSHOT_ID=42\n";

        RollingOptionHistoricalQueryOutcome outcome = RollingOptionHistoricalQueryClient.parse(stdout);

        assertThat(outcome.rows()).hasSize(1);
        RollingOptionObservationRow row = outcome.rows().get(0);
        assertThat(row.recordId()).isEqualTo("rec-1");
        assertThat(row.rollingSeriesId()).isEqualTo("series-1");
        assertThat(row.strikeLabel()).isEqualTo("ATM");
        assertThat(row.optionType()).isEqualTo("CE");
        assertThat(row.volume()).isEqualTo(500L);
        assertThat(row.openInterest()).isEqualTo(250L);
        assertThat(row.actualStrike()).isEqualByComparingTo("22000.0000");
        assertThat(row.intervalMinutes()).isEqualTo(5);
        assertThat(row.schemaVersion()).isEqualTo(1);
        assertThat(outcome.truncated()).isFalse();
        assertThat(outcome.resolvedSnapshotId()).isEqualTo(42L);
    }

    @Test
    void parsesNullableFieldsAsNullWhenEmpty() {
        String[] fields = {
                "ROW", "rec-1", "series-1", "ATM_RELATIVE_ROLLING_OPTION", "DHAN", "13", "NSE_FNO",
                "OPTIDX", "CURRENT", "0", "ATM", "CE", "1704153600000",
                "", "", "", "", "", "", "", "", "", // open..impliedVolatility (9 nullable fields)
                "job-1", "chunk-1", "1704153600000", "1", "5"
        };
        String rowWithNulls = String.join("|", fields);
        String stdout = rowWithNulls + "\nCOUNT=1\nTRUNCATED=false\nSNAPSHOT_ID=NONE\n";

        RollingOptionHistoricalQueryOutcome outcome = RollingOptionHistoricalQueryClient.parse(stdout);
        RollingOptionObservationRow row = outcome.rows().get(0);
        assertThat(row.open()).isNull();
        assertThat(row.volume()).isNull();
        assertThat(row.openInterest()).isNull();
        assertThat(row.actualStrike()).isNull();
        assertThat(row.underlyingSpot()).isNull();
        assertThat(row.impliedVolatility()).isNull();
        assertThat(outcome.resolvedSnapshotId()).isNull();
    }

    @Test
    void throwsOnMalformedRowLine() {
        String stdout = "ROW|not|enough|fields\nCOUNT=0\nTRUNCATED=false\nSNAPSHOT_ID=NONE\n";
        assertThatThrownBy(() -> RollingOptionHistoricalQueryClient.parse(stdout))
                .isInstanceOf(IcebergQueryFailedException.class);
    }

    @Test
    void queryThrowsWhenJarMissing() {
        RollingOptionHistoricalQueryClient client =
                new RollingOptionHistoricalQueryClient("nonexistent-path/no-such.jar", 5);
        assertThatThrownBy(() -> client.query(
                "series-1", java.time.Instant.parse("2024-01-01T00:00:00Z"),
                java.time.Instant.parse("2024-01-02T00:00:00Z"), null, 100))
                .isInstanceOf(IcebergQueryFailedException.class);
    }
}
