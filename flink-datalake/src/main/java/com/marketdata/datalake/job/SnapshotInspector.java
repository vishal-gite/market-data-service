package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.jdbc.JdbcCatalog;

/**
 * Tiny, Flink-free entrypoint used purely for p52-flink-orchestration's "Iceberg commit
 * reconciliation" requirement: after the Spring application observes (via Flink's REST API)
 * that a {@code DatasetDerivationJob} run reached a terminal state, it needs to know which
 * Iceberg snapshot (if any) that run actually committed, to record {@code
 * dataset_processing_jobs.produced_iceberg_snapshot_id} before marking the row {@code COMPLETED}.
 *
 * <p>Deliberately NOT exposed as a library call from the Spring application: {@code
 * flink-datalake}'s module javadoc explicitly documents that this module, the Spring app, and
 * the Rust sidecar are three independently built artifacts that only communicate at runtime
 * (over Kafka, or here, via a short-lived process invocation) -- never via a shared classpath,
 * specifically to avoid Iceberg/Hadoop/AWS-SDK's old pinned Guava/Jackson/Netty shades
 * conflicting with the Spring Boot application's own dependency graph. A one-shot {@code java
 * -cp flink-datalake-job.jar com.marketdata.datalake.job.SnapshotInspector} process invocation
 * (see {@code com.marketdata.historical.derivation.IcebergSnapshotInspectorClient} in the main
 * module) preserves that boundary while still letting the Spring app discover the real,
 * currently-committed snapshot id.</p>
 *
 * <p>Prints exactly one line to stdout: {@code SNAPSHOT_ID=<id>} if the table has a current
 * snapshot, or {@code SNAPSHOT_ID=NONE} if the table has never been written to (an empty Iceberg
 * table has a null current snapshot) -- deliberately not JSON, to keep the caller's parsing
 * trivial and avoid a Jackson version dependency on the caller side entirely.</p>
 *
 * <p><b>Task 1.5 / resolve-latest mode</b>: invoked as {@code SnapshotInspector resolve-latest
 * <id1> <id2> ...}, resolves which of the given candidate snapshot ids is logically newest using
 * each snapshot's real Iceberg {@code sequenceNumber()} -- Iceberg guarantees this is strictly
 * increasing with every table commit (format-version 2), unlike the numeric {@code snapshot-id}
 * value itself, which Iceberg assigns essentially at random
 * ({@code SnapshotIdGeneratorUtil}/{@code ThreadLocalRandom}) and carries no ordering guarantee
 * whatsoever. Comparing raw snapshot ids to determine "latest" (as {@code
 * RevisionSnapshotResolver} previously did via {@code max(snapshotId)}) is therefore a
 * correctness bug, not merely an unlikely edge case. Prints {@code SNAPSHOT_ID=<id>} for the
 * winning candidate, or exits non-zero with a stderr message if any candidate id no longer
 * resolves to a snapshot in the table (e.g. expired by maintenance) -- never silently falls back
 * to numeric comparison.</p>
 */
public final class SnapshotInspector {

    private SnapshotInspector() {
    }

    public static void main(String[] args) {
        IcebergBootstrapConfig icebergConfig = IcebergBootstrapConfig.fromEnv(System.getenv());
        JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig);
        Table table = catalog.loadTable(TableIdentifier.of(
                HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));

        if (args.length > 0 && "resolve-latest".equals(args[0])) {
            long[] candidateIds = new long[args.length - 1];
            for (int i = 1; i < args.length; i++) {
                candidateIds[i - 1] = Long.parseLong(args[i]);
            }
            long resolved = resolveLatestBySequenceNumber(table, candidateIds);
            System.out.println("SNAPSHOT_ID=" + resolved);
            return;
        }

        Long snapshotId = currentSnapshotId(table);
        System.out.println("SNAPSHOT_ID=" + (snapshotId == null ? "NONE" : snapshotId));
    }

    /** Extracted for direct unit testing without a subprocess. */
    static Long currentSnapshotId(Table table) {
        return table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();
    }

    /**
     * Resolves which of {@code candidateIds} is logically newest using each snapshot's real
     * Iceberg {@code sequenceNumber()} (strictly increasing with every commit), not the raw
     * snapshot id value (see class javadoc). Fails fast (never silently substitutes/guesses) if
     * a candidate id no longer resolves to a snapshot in the table, or if the candidate list is
     * empty.
     */
    static long resolveLatestBySequenceNumber(Table table, long[] candidateIds) {
        if (candidateIds.length == 0) {
            throw new IllegalArgumentException("resolve-latest requires at least one candidate snapshot id");
        }
        long bestId = candidateIds[0];
        Long bestSequenceNumber = null;
        for (long candidateId : candidateIds) {
            org.apache.iceberg.Snapshot snapshot = table.snapshot(candidateId);
            if (snapshot == null) {
                throw new IllegalStateException(
                        "Candidate snapshot id " + candidateId + " no longer exists in table "
                                + table.name() + " (expired by maintenance?); cannot resolve a trustworthy pin.");
            }
            long sequenceNumber = snapshot.sequenceNumber();
            if (bestSequenceNumber == null || sequenceNumber > bestSequenceNumber) {
                bestSequenceNumber = sequenceNumber;
                bestId = candidateId;
            }
        }
        return bestId;
    }
}
