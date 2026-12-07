package com.marketdata.historical.derivation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Invokes {@code com.marketdata.datalake.job.SnapshotInspector} (flink-datalake module) as a
 * short-lived subprocess to read the current Iceberg table snapshot id, without adding
 * Iceberg/Hadoop/AWS-SDK dependencies to this Spring module's own classpath (see {@code
 * flink-datalake/pom.xml} module javadoc for why that boundary is deliberate).
 *
 * <p>No-op (returns {@link Optional#empty()}) if the jar is not present, matching the existing
 * codebase convention of graceful no-op when optional infra isn't configured for the current
 * environment (e.g. {@code DatasetManifestPublicationRecoveryScheduler} when its repository bean
 * is absent).</p>
 */
@Component
public class IcebergSnapshotInspectorClient {

    private static final Logger log = LoggerFactory.getLogger(IcebergSnapshotInspectorClient.class);
    private static final String INSPECTOR_MAIN_CLASS = "com.marketdata.datalake.job.SnapshotInspector";

    private final String jarPath;
    private final long timeoutSeconds;

    public IcebergSnapshotInspectorClient(
            @Value("${marketdata.historical.derivation.flink.jar-path:flink-datalake/target/flink-datalake-job.jar}") String jarPath,
            @Value("${marketdata.historical.derivation.snapshot-inspector.timeout-seconds:60}") long timeoutSeconds
    ) {
        this.jarPath = jarPath;
        this.timeoutSeconds = timeoutSeconds;
    }

    /** @return the current committed Iceberg snapshot id, or empty if the jar is missing, the
     *          table has no snapshot yet (newly created/empty), or the inspector failed. */
    public Optional<Long> currentSnapshotId() {
        if (!Files.exists(Path.of(jarPath))) {
            log.debug("Iceberg snapshot inspector jar not found at {}; skipping snapshot reconciliation.", jarPath);
            return Optional.empty();
        }
        try {
            ProcessBuilder pb = new ProcessBuilder("java", "-cp", jarPath, INSPECTOR_MAIN_CLASS);
            pb.redirectErrorStream(false);
            Process process = pb.start();
            String stdout = readFully(process.getInputStream());
            String stderr = readFully(process.getErrorStream());
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                log.warn("Iceberg snapshot inspector timed out after {}s", timeoutSeconds);
                return Optional.empty();
            }
            if (process.exitValue() != 0) {
                log.warn("Iceberg snapshot inspector exited with code {}: stderr={}", process.exitValue(), stderr);
                return Optional.empty();
            }
            return parseSnapshotId(stdout);
        } catch (IOException e) {
            log.warn("Failed to invoke Iceberg snapshot inspector: {}", e.getMessage());
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for Iceberg snapshot inspector");
            return Optional.empty();
        }
    }

    /**
     * Resolves which of {@code candidateSnapshotIds} is logically newest in the table's real
     * commit ancestry (via Iceberg's strictly-increasing {@code sequenceNumber()}), rather than
     * by raw numeric snapshot-id comparison, which carries no ordering guarantee whatsoever (see
     * {@code SnapshotInspector} class javadoc / Task 1.5 / KI-09).
     *
     * <p><b>Batch 3 / R1.05 fix</b>: a single-candidate call previously short-circuited straight
     * back to the caller without ever invoking the subprocess, meaning the single most common
     * case (a revision backed by exactly one source job) never verified that its pinned snapshot
     * id still exists in the table. A pin whose snapshot had since been expired by {@code
     * IcebergCompactionJob}'s {@code ExpireSnapshots} maintenance task would therefore resolve
     * "successfully" here and only fail much later, deep inside the query/export subprocess's own
     * {@code useSnapshot()} precondition check — an avoidable, confusing failure path, and a risk
     * that a caller not going through that exact code path could silently misbehave instead. Every
     * candidate count, including one, is now verified via the same subprocess call ({@code
     * SnapshotInspector resolve-latest}), which fails loudly if a candidate id no longer resolves
     * to a snapshot in the table.</p>
     *
     * @return the resolved snapshot id, or empty if the jar is missing, a candidate id no longer
     *          resolves to a snapshot in the table, the subprocess timed out/failed, or the
     *          candidate list is empty. Callers must treat empty as a hard failure (never
     *          silently fall back to numeric comparison).
     */
    public Optional<Long> resolveLatest(java.util.List<Long> candidateSnapshotIds) {
        if (candidateSnapshotIds.isEmpty()) {
            log.warn("resolveLatest called with an empty candidate list");
            return Optional.empty();
        }
        if (!Files.exists(Path.of(jarPath))) {
            log.warn("Iceberg snapshot inspector jar not found at {}; cannot resolve latest among {} candidates.",
                    jarPath, candidateSnapshotIds.size());
            return Optional.empty();
        }
        try {
            java.util.List<String> command = new java.util.ArrayList<>(
                    java.util.List.of("java", "-cp", jarPath, INSPECTOR_MAIN_CLASS, "resolve-latest"));
            candidateSnapshotIds.forEach(id -> command.add(String.valueOf(id)));
            ProcessBuilder pb = new ProcessBuilder(command);
            pb.redirectErrorStream(false);
            Process process = pb.start();
            String stdout = readFully(process.getInputStream());
            String stderr = readFully(process.getErrorStream());
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                log.warn("Iceberg snapshot inspector (resolve-latest) timed out after {}s", timeoutSeconds);
                return Optional.empty();
            }
            if (process.exitValue() != 0) {
                log.warn("Iceberg snapshot inspector (resolve-latest) exited with code {}: stderr={}",
                        process.exitValue(), stderr);
                return Optional.empty();
            }
            return parseSnapshotId(stdout);
        } catch (IOException e) {
            log.warn("Failed to invoke Iceberg snapshot inspector (resolve-latest): {}", e.getMessage());
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for Iceberg snapshot inspector (resolve-latest)");
            return Optional.empty();
        }
    }

    /**
     * Part 1 residual remediation (item 3 / KI-41): invokes {@code SnapshotInspector verify-job
     * <jobId>} to check whether any row with this job's {@code source_job_id} exists in the
     * current Iceberg snapshot of {@code historical.candles} -- bounded, filter-pushdown
     * verification (short-circuits on the first matching data file), not a full table scan.
     *
     * @return {@link Boolean#TRUE}/{@link Boolean#FALSE} if the inspector ran successfully, or
     *          empty if the jar is missing, the subprocess timed out/failed, or output could not
     *          be parsed -- callers must treat empty as "unknown", never as "not committed".
     */
    public Optional<Boolean> verifyJobCommitted(String jobId) {
        if (!Files.exists(Path.of(jarPath))) {
            log.debug("Iceberg snapshot inspector jar not found at {}; cannot verify job commit for {}.", jarPath, jobId);
            return Optional.empty();
        }
        try {
            ProcessBuilder pb = new ProcessBuilder("java", "-cp", jarPath, INSPECTOR_MAIN_CLASS, "verify-job", jobId);
            pb.redirectErrorStream(false);
            Process process = pb.start();
            String stdout = readFully(process.getInputStream());
            String stderr = readFully(process.getErrorStream());
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                log.warn("Iceberg snapshot inspector (verify-job) timed out after {}s for job {}", timeoutSeconds, jobId);
                return Optional.empty();
            }
            if (process.exitValue() != 0) {
                log.warn("Iceberg snapshot inspector (verify-job) exited with code {} for job {}: stderr={}",
                        process.exitValue(), jobId, stderr);
                return Optional.empty();
            }
            return parseJobCommitted(stdout);
        } catch (IOException e) {
            log.warn("Failed to invoke Iceberg snapshot inspector (verify-job) for job {}: {}", jobId, e.getMessage());
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for Iceberg snapshot inspector (verify-job) for job {}", jobId);
            return Optional.empty();
        }
    }

    /**
     * Batch 3 / R1.02: invokes {@code SnapshotInspector job-commit-count <jobId>} to count the
     * number of distinct, genuinely-visible (post-delete) rows committed for this job id, so
     * archival-coverage reconciliation can compare a count of distinct expected observations
     * against a count of distinct committed rows -- not merely "at least one row exists".
     *
     * @return the distinct committed row count, or empty if the jar is missing, the subprocess
     *          timed out/failed, or output could not be parsed -- callers must treat empty as
     *          "unknown", never as zero.
     */
    public Optional<Long> countJobCommittedRows(String jobId) {
        if (!Files.exists(Path.of(jarPath))) {
            log.debug("Iceberg snapshot inspector jar not found at {}; cannot count committed rows for {}.", jarPath, jobId);
            return Optional.empty();
        }
        try {
            ProcessBuilder pb = new ProcessBuilder(
                    "java", "-cp", jarPath, INSPECTOR_MAIN_CLASS, "job-commit-count", jobId);
            pb.redirectErrorStream(false);
            Process process = pb.start();
            String stdout = readFully(process.getInputStream());
            String stderr = readFully(process.getErrorStream());
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                log.warn("Iceberg snapshot inspector (job-commit-count) timed out after {}s for job {}", timeoutSeconds, jobId);
                return Optional.empty();
            }
            if (process.exitValue() != 0) {
                log.warn("Iceberg snapshot inspector (job-commit-count) exited with code {} for job {}: stderr={}",
                        process.exitValue(), jobId, stderr);
                return Optional.empty();
            }
            return parseJobRowCount(stdout);
        } catch (IOException e) {
            log.warn("Failed to invoke Iceberg snapshot inspector (job-commit-count) for job {}: {}", jobId, e.getMessage());
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for Iceberg snapshot inspector (job-commit-count) for job {}", jobId);
            return Optional.empty();
        }
    }

    /**
     * Batch 3 / R1.06: invokes {@code SnapshotInspector resolve-job-snapshot <afterSnapshotId>
     * <operationId...>} to resolve the single Iceberg snapshot that first made every listed
     * derivation task's output rows visible, bounded to snapshots committed after {@code
     * afterSnapshotId} (typically the job's own pre-submission baseline). This replaces
     * inferring "the produced snapshot" from the table's current global HEAD at poll time, which
     * an unrelated concurrent commit could satisfy without this job having committed anything.
     *
     * @return the resolved snapshot id, or empty if the jar is missing, the subprocess
     *          timed out/failed, or not every operation id's output is yet visible -- callers
     *          must treat empty as "not yet confirmed", never as proof of failure.
     */
    public Optional<Long> resolveJobSnapshot(java.util.List<String> operationIds, Long afterSnapshotId) {
        if (operationIds.isEmpty()) {
            return Optional.empty();
        }
        if (!Files.exists(Path.of(jarPath))) {
            log.debug("Iceberg snapshot inspector jar not found at {}; cannot resolve job snapshot for {} operation(s).",
                    jarPath, operationIds.size());
            return Optional.empty();
        }
        try {
            java.util.List<String> command = new java.util.ArrayList<>(java.util.List.of(
                    "java", "-cp", jarPath, INSPECTOR_MAIN_CLASS, "resolve-job-snapshot",
                    afterSnapshotId == null ? "NONE" : String.valueOf(afterSnapshotId)));
            command.addAll(operationIds);
            ProcessBuilder pb = new ProcessBuilder(command);
            pb.redirectErrorStream(false);
            Process process = pb.start();
            String stdout = readFully(process.getInputStream());
            String stderr = readFully(process.getErrorStream());
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                log.warn("Iceberg snapshot inspector (resolve-job-snapshot) timed out after {}s", timeoutSeconds);
                return Optional.empty();
            }
            if (process.exitValue() != 0) {
                log.warn("Iceberg snapshot inspector (resolve-job-snapshot) exited with code {}: stderr={}",
                        process.exitValue(), stderr);
                return Optional.empty();
            }
            return parseJobSnapshot(stdout);
        } catch (IOException e) {
            log.warn("Failed to invoke Iceberg snapshot inspector (resolve-job-snapshot): {}", e.getMessage());
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for Iceberg snapshot inspector (resolve-job-snapshot)");
            return Optional.empty();
        }
    }

    static Optional<Boolean> parseJobCommitted(String stdout) {
        for (String line : stdout.lines().toList()) {
            String trimmed = line.trim();
            if (trimmed.startsWith("JOB_COMMITTED=")) {
                String value = trimmed.substring("JOB_COMMITTED=".length());
                if ("true".equalsIgnoreCase(value)) {
                    return Optional.of(Boolean.TRUE);
                }
                if ("false".equalsIgnoreCase(value)) {
                    return Optional.of(Boolean.FALSE);
                }
                log.warn("Iceberg snapshot inspector printed unparsable JOB_COMMITTED value: {}", value);
                return Optional.empty();
            }
        }
        log.warn("Iceberg snapshot inspector output did not contain a JOB_COMMITTED line: {}", stdout);
        return Optional.empty();
    }

    static Optional<Long> parseSnapshotId(String stdout) {
        for (String line : stdout.lines().toList()) {
            String trimmed = line.trim();
            if (trimmed.startsWith("SNAPSHOT_ID=")) {
                String value = trimmed.substring("SNAPSHOT_ID=".length());
                if ("NONE".equals(value)) {
                    return Optional.empty();
                }
                try {
                    return Optional.of(Long.parseLong(value));
                } catch (NumberFormatException e) {
                    log.warn("Iceberg snapshot inspector printed unparsable snapshot id: {}", value);
                    return Optional.empty();
                }
            }
        }
        log.warn("Iceberg snapshot inspector output did not contain a SNAPSHOT_ID line: {}", stdout);
        return Optional.empty();
    }

    static Optional<Long> parseJobRowCount(String stdout) {
        for (String line : stdout.lines().toList()) {
            String trimmed = line.trim();
            if (trimmed.startsWith("JOB_ROW_COUNT=")) {
                String value = trimmed.substring("JOB_ROW_COUNT=".length());
                try {
                    return Optional.of(Long.parseLong(value));
                } catch (NumberFormatException e) {
                    log.warn("Iceberg snapshot inspector printed unparsable JOB_ROW_COUNT value: {}", value);
                    return Optional.empty();
                }
            }
        }
        log.warn("Iceberg snapshot inspector output did not contain a JOB_ROW_COUNT line: {}", stdout);
        return Optional.empty();
    }

    static Optional<Long> parseJobSnapshot(String stdout) {
        for (String line : stdout.lines().toList()) {
            String trimmed = line.trim();
            if (trimmed.startsWith("JOB_SNAPSHOT=")) {
                String value = trimmed.substring("JOB_SNAPSHOT=".length());
                if ("NONE".equals(value)) {
                    return Optional.empty();
                }
                try {
                    return Optional.of(Long.parseLong(value));
                } catch (NumberFormatException e) {
                    log.warn("Iceberg snapshot inspector printed unparsable JOB_SNAPSHOT value: {}", value);
                    return Optional.empty();
                }
            }
        }
        log.warn("Iceberg snapshot inspector output did not contain a JOB_SNAPSHOT line: {}", stdout);
        return Optional.empty();
    }

    private static String readFully(java.io.InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line).append('\n');
            }
        }
        return sb.toString();
    }
}
