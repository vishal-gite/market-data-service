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
 */
public final class SnapshotInspector {

    private SnapshotInspector() {
    }

    public static void main(String[] args) {
        IcebergBootstrapConfig icebergConfig = IcebergBootstrapConfig.fromEnv(System.getenv());
        JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig);
        Table table = catalog.loadTable(TableIdentifier.of(
                HistoricalCandleIcebergSchema.NAMESPACE, HistoricalCandleIcebergSchema.TABLE_NAME));
        Long snapshotId = currentSnapshotId(table);
        System.out.println("SNAPSHOT_ID=" + (snapshotId == null ? "NONE" : snapshotId));
    }

    /** Extracted for direct unit testing without a subprocess. */
    static Long currentSnapshotId(Table table) {
        return table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();
    }
}
