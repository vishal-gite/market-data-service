package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema;
import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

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
 *
 * <p><b>Part 1 residual remediation / KI-41 ({@code verify-job} mode)</b>: invoked as {@code
 * SnapshotInspector verify-job <jobId>}, checks whether any row carrying this {@code source_job_id}
 * exists in the table's current snapshot -- i.e. whether this job's candles have actually been
 * committed to the data lake, not merely sent to the Kafka archive topic that feeds it. Prints
 * {@code JOB_COMMITTED=true} or {@code JOB_COMMITTED=false}.</p>
 *
 * <p><b>Batch 3 / R1.01 fix</b>: {@code verify-job} (and the new {@code job-commit-count} mode
 * below) now read actual row data via {@link IcebergGenerics} rather than merely planning
 * candidate data files ({@code TableScan#planFiles()}). Planning only proves a file *might*
 * contain a matching row at the manifest/column-stats level; it never applies equality or
 * position deletes, so a row that was logically deleted (e.g. superseded by
 * {@code IcebergRowDeltaWriter}'s authoritative-replace semantics) could still produce a
 * false-positive {@code JOB_COMMITTED=true}. A real {@link IcebergGenerics} row scan applies
 * delete files the same way any other reader of the table would, so presence here means the row
 * is genuinely visible, not merely once-written.</p>
 *
 * <p><b>Batch 3 / R1.02 ({@code job-commit-count} mode)</b>: invoked as {@code SnapshotInspector
 * job-commit-count <jobId>}, counts the number of <em>distinct</em> {@code record_id} values
 * actually visible (post-delete) for this {@code source_job_id}, so callers can reconcile
 * complete archival coverage (distinct expected observations vs. distinct committed rows), not
 * merely "at least one row landed". Prints {@code JOB_ROW_COUNT=<n>}.</p>
 *
 * <p><b>Batch 3 / R1.06 ({@code resolve-job-snapshot} mode)</b>: invoked as {@code
 * SnapshotInspector resolve-job-snapshot <afterSnapshotIdOrNONE> <operationId1> [operationId2 ...]},
 * resolves the single Iceberg snapshot that first made every listed derivation task's
 * ({@code source_job_id == operationId}) output rows visible, by walking the table's snapshot
 * history in ascending {@code sequenceNumber()} order (never by inferring "whatever the current
 * table HEAD happens to be" at some arbitrary later poll instant, which an unrelated concurrent
 * commit -- another derivation job, a correction, or compaction -- could have since advanced).
 * {@code afterSnapshotIdOrNONE} bounds the walk to snapshots committed no earlier than that
 * baseline (typically the job's own {@code pre_submission_iceberg_snapshot_id}), keeping the scan
 * bounded rather than unconditionally walking the table's entire history. Prints {@code
 * JOB_SNAPSHOT=<id>} (the latest-by-sequence-number of each task's own first-visible snapshot)
 * once every listed operation id has a visible row, or {@code JOB_SNAPSHOT=NONE} if any operation
 * id's output is not yet visible in any candidate snapshot.</p>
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

        if (args.length > 1 && "verify-job".equals(args[0])) {
            boolean committed = isJobCommitted(table, args[1]);
            System.out.println("JOB_COMMITTED=" + committed);
            return;
        }

        if (args.length > 1 && "job-commit-count".equals(args[0])) {
            long count = distinctCommittedRowCount(table, args[1]);
            System.out.println("JOB_ROW_COUNT=" + count);
            return;
        }

        if (args.length > 2 && "resolve-job-snapshot".equals(args[0])) {
            Long afterSnapshotId = "NONE".equals(args[1]) ? null : Long.parseLong(args[1]);
            List<String> operationIds = new ArrayList<>();
            for (int i = 2; i < args.length; i++) {
                operationIds.add(args[i]);
            }
            Long resolved = resolveJobSnapshot(table, afterSnapshotId, operationIds);
            System.out.println("JOB_SNAPSHOT=" + (resolved == null ? "NONE" : resolved));
            return;
        }

        Long snapshotId = currentSnapshotId(table);
        System.out.println("SNAPSHOT_ID=" + (snapshotId == null ? "NONE" : snapshotId));
    }

    /**
     * Batch 3 / R1.01: a genuine row-level visibility check for whether any row with {@code
     * source_job_id == jobId} is currently visible (i.e. not removed by an equality or position
     * delete) in the table's current snapshot. Unlike {@code TableScan#planFiles()}, {@link
     * IcebergGenerics#read} materializes rows through Iceberg's normal delete-filtering read
     * path, so a logically-deleted/superseded row can never produce a false-positive result.
     */
    static boolean isJobCommitted(Table table, String jobId) {
        if (table.currentSnapshot() == null) {
            return false;
        }
        Expression filter = Expressions.equal("source_job_id", jobId);
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).where(filter).build()) {
            return rows.iterator().hasNext();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read Iceberg rows for source_job_id=" + jobId, e);
        }
    }

    /**
     * Batch 3 / R1.02: counts the distinct {@code record_id} values actually visible for this
     * {@code source_job_id}, so a caller reconciling archival completeness can compare a count of
     * distinct expected logical observations against a count of distinct, genuinely-committed
     * rows -- never merely "at least one row exists" -- and so that a duplicate committed row
     * (e.g. a retried archival publish that also replayed into Iceberg) cannot silently
     * compensate for a different, genuinely missing observation.
     */
    static long distinctCommittedRowCount(Table table, String jobId) {
        if (table.currentSnapshot() == null) {
            return 0L;
        }
        Expression filter = Expressions.equal("source_job_id", jobId);
        Set<String> recordIds = new HashSet<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).where(filter).build()) {
            for (Record row : rows) {
                Object recordId = row.getField("record_id");
                recordIds.add(String.valueOf(recordId));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read Iceberg rows for source_job_id=" + jobId, e);
        }
        return recordIds.size();
    }

    /**
     * Batch 3 / R1.06: resolves the Iceberg snapshot that first made every one of {@code
     * operationIds}' rows visible, by walking the table's snapshot history in ascending {@code
     * sequenceNumber()} order starting strictly after {@code afterSnapshotId} (or from the
     * beginning of history if {@code null}). Returns the maximum (by sequence number) of each
     * operation id's own earliest-visible snapshot once all are found, or {@code null} if the
     * walk exhausts every candidate snapshot without finding a visible row for at least one
     * operation id -- callers must treat {@code null} as "not yet confirmed", never as proof of
     * absence (a row may simply not have committed yet, or maintenance may have expired the
     * relevant snapshot before this call ran).
     */
    static Long resolveJobSnapshot(Table table, Long afterSnapshotId, List<String> operationIds) {
        if (operationIds.isEmpty()) {
            return null;
        }
        if (table.currentSnapshot() == null) {
            return null;
        }
        Long afterSequenceNumber = null;
        if (afterSnapshotId != null) {
            Snapshot baseline = table.snapshot(afterSnapshotId);
            afterSequenceNumber = baseline == null ? null : baseline.sequenceNumber();
        }

        List<Snapshot> candidates = new ArrayList<>();
        for (Snapshot snapshot : table.snapshots()) {
            if (afterSequenceNumber == null || snapshot.sequenceNumber() > afterSequenceNumber) {
                candidates.add(snapshot);
            }
        }
        candidates.sort(Comparator.comparingLong(Snapshot::sequenceNumber));

        Set<String> remaining = new HashSet<>(operationIds);
        Long bestSequenceNumber = null;
        Long bestSnapshotId = null;
        for (Snapshot candidate : candidates) {
            if (remaining.isEmpty()) {
                break;
            }
            Expression filter = Expressions.alwaysFalse();
            for (String operationId : remaining) {
                filter = Expressions.or(filter, Expressions.equal("source_job_id", operationId));
            }
            Set<String> foundThisSnapshot = new HashSet<>();
            try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                    .useSnapshot(candidate.snapshotId())
                    .where(filter)
                    .build()) {
                for (Record row : rows) {
                    Object sourceJobId = row.getField("source_job_id");
                    if (sourceJobId != null && remaining.contains(sourceJobId.toString())) {
                        foundThisSnapshot.add(sourceJobId.toString());
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(
                        "Failed to read Iceberg rows at snapshot " + candidate.snapshotId(), e);
            }
            if (!foundThisSnapshot.isEmpty()) {
                remaining.removeAll(foundThisSnapshot);
                if (bestSequenceNumber == null || candidate.sequenceNumber() > bestSequenceNumber) {
                    bestSequenceNumber = candidate.sequenceNumber();
                    bestSnapshotId = candidate.snapshotId();
                }
            }
        }
        return remaining.isEmpty() ? bestSnapshotId : null;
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
