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
    void resolveLatestInvokesTheSubprocessEvenForASingleCandidateAndFailsWhenJarIsMissing() {
        // Batch 3 / R1.05: a single candidate must no longer short-circuit without verification —
        // with the jar missing (simulating "cannot confirm"), this must report empty, not the
        // candidate itself, since existence can no longer be assumed.
        IcebergSnapshotInspectorClient client =
                new IcebergSnapshotInspectorClient("nonexistent-path/no-such.jar", 5);

        assertThat(client.resolveLatest(java.util.List.of(777L))).isEmpty();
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
