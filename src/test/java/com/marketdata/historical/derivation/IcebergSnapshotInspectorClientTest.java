package com.marketdata.historical.derivation;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergSnapshotInspectorClientTest {

    @Test
    void parsesExplicitSnapshotId() {
        assertThat(IcebergSnapshotInspectorClient.parseSnapshotId("SNAPSHOT_ID=1234567890\n"))
                .contains(1234567890L);
    }

    @Test
    void parsesNoneAsEmpty() {
        assertThat(IcebergSnapshotInspectorClient.parseSnapshotId("SNAPSHOT_ID=NONE\n")).isEmpty();
    }

    @Test
    void returnsEmptyForMalformedOutput() {
        assertThat(IcebergSnapshotInspectorClient.parseSnapshotId("garbage\nmore garbage")).isEmpty();
    }

    @Test
    void ignoresLeadingNoiseLinesAndFindsTheSnapshotIdLine() {
        assertThat(IcebergSnapshotInspectorClient.parseSnapshotId(
                "SLF4J: some warning\nSNAPSHOT_ID=42\n")).contains(42L);
    }

    @Test
    void returnsEmptyForUnparsableNumericValue() {
        assertThat(IcebergSnapshotInspectorClient.parseSnapshotId("SNAPSHOT_ID=not-a-number")).isEmpty();
    }

    @Test
    void currentSnapshotIdReturnsEmptyWhenJarIsMissing() {
        IcebergSnapshotInspectorClient client =
                new IcebergSnapshotInspectorClient("nonexistent-path/no-such.jar", 5);

        assertThat(client.currentSnapshotId()).isEmpty();
    }

    @Test
    void resolveLatestShortCircuitsForASingleCandidateWithoutSpawningAProcess() {
        // Even with a nonexistent jar path, a single candidate must resolve trivially: no
        // subprocess is needed to pick "the latest of one".
        IcebergSnapshotInspectorClient client =
                new IcebergSnapshotInspectorClient("nonexistent-path/no-such.jar", 5);

        assertThat(client.resolveLatest(java.util.List.of(777L))).contains(777L);
    }

    @Test
    void resolveLatestReturnsEmptyForAnEmptyCandidateList() {
        IcebergSnapshotInspectorClient client =
                new IcebergSnapshotInspectorClient("nonexistent-path/no-such.jar", 5);

        assertThat(client.resolveLatest(java.util.List.of())).isEmpty();
    }

    @Test
    void resolveLatestReturnsEmptyWhenJarIsMissingAndMultipleCandidatesRequireTheSubprocess() {
        IcebergSnapshotInspectorClient client =
                new IcebergSnapshotInspectorClient("nonexistent-path/no-such.jar", 5);

        assertThat(client.resolveLatest(java.util.List.of(1L, 2L))).isEmpty();
    }
}
