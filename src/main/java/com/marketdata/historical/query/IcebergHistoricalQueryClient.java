package com.marketdata.historical.query;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Invokes {@code com.marketdata.datalake.job.IcebergHistoricalQueryReader} (flink-datalake
 * module) as a short-lived subprocess to read a bounded, snapshot-aware slice of {@code
 * historical.candles}, without adding Iceberg/Hadoop/AWS-SDK dependencies to this Spring
 * module's own classpath — same architectural pattern, and same jar, as {@link
 * IcebergSnapshotInspectorClient} (see {@code flink-datalake/pom.xml} module javadoc for why
 * that boundary is deliberate).
 *
 * <p>Throws {@link IcebergQueryFailedException} rather than returning an empty/best-effort
 * result on any failure (missing jar, timeout, non-zero exit, unparsable output): unlike the
 * snapshot-id reconciliation use case (where "unknown" is a safe, already-handled outcome),
 * silently returning no rows here would be indistinguishable from "genuinely no data in this
 * range" — the exact "silently substituted/incorrect data" failure mode the Batch 5.5 mandate
 * explicitly forbids.</p>
 */
@Component
public class IcebergHistoricalQueryClient {

    private static final Logger log = LoggerFactory.getLogger(IcebergHistoricalQueryClient.class);
    private static final String QUERY_MAIN_CLASS = "com.marketdata.datalake.job.IcebergHistoricalQueryReader";

    private final String jarPath;
    private final long timeoutSeconds;

    public IcebergHistoricalQueryClient(
            @Value("${marketdata.historical.derivation.flink.jar-path:flink-datalake/target/flink-datalake-job.jar}") String jarPath,
            @Value("${marketdata.historical.query.timeout-seconds:30}") long timeoutSeconds
    ) {
        this.jarPath = jarPath;
        this.timeoutSeconds = timeoutSeconds;
    }

    public HistoricalCandleQueryOutcome query(
            String canonicalInstrumentId, String timeframe, Instant from, Instant to,
            Long snapshotId, int maxRows
    ) {
        if (!Files.exists(Path.of(jarPath))) {
            throw new IcebergQueryFailedException(
                    "Iceberg query reader jar not found at " + jarPath + "; historical query infrastructure "
                            + "is not deployed in this environment.");
        }
        try {
            ProcessBuilder pb = new ProcessBuilder("java", "-cp", jarPath, QUERY_MAIN_CLASS);
            pb.environment().put("QUERY_CANONICAL_INSTRUMENT_ID", canonicalInstrumentId);
            pb.environment().put("QUERY_TIMEFRAME", timeframe);
            pb.environment().put("QUERY_FROM", from.toString());
            pb.environment().put("QUERY_TO", to.toString());
            pb.environment().put("QUERY_SNAPSHOT_ID", snapshotId == null ? "LATEST" : String.valueOf(snapshotId));
            pb.environment().put("QUERY_MAX_ROWS", String.valueOf(maxRows));
            pb.redirectErrorStream(false);

            Process process = pb.start();
            String stdout = readFully(process.getInputStream());
            String stderr = readFully(process.getErrorStream());
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                throw new IcebergQueryFailedException(
                        "Iceberg historical query timed out after " + timeoutSeconds + "s");
            }
            if (process.exitValue() != 0) {
                throw new IcebergQueryFailedException(
                        "Iceberg historical query exited with code " + process.exitValue() + ": " + stderr);
            }
            return parse(stdout);
        } catch (IOException e) {
            throw new IcebergQueryFailedException("Failed to invoke Iceberg historical query reader: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IcebergQueryFailedException("Interrupted while waiting for Iceberg historical query reader", e);
        }
    }

    static HistoricalCandleQueryOutcome parse(String stdout) {
        List<HistoricalCandleRow> rows = new ArrayList<>();
        boolean truncated = false;
        Long resolvedSnapshotId = null;
        for (String line : stdout.lines().toList()) {
            String trimmed = line.trim();
            if (trimmed.startsWith("ROW|")) {
                rows.add(parseRow(trimmed));
            } else if (trimmed.startsWith("TRUNCATED=")) {
                truncated = Boolean.parseBoolean(trimmed.substring("TRUNCATED=".length()));
            } else if (trimmed.startsWith("SNAPSHOT_ID=")) {
                String value = trimmed.substring("SNAPSHOT_ID=".length());
                resolvedSnapshotId = "NONE".equals(value) ? null : Long.parseLong(value);
            }
        }
        return new HistoricalCandleQueryOutcome(rows, truncated, resolvedSnapshotId);
    }

    private static HistoricalCandleRow parseRow(String line) {
        // ROW|bucketStartMillis|bucketEndMillis|open|high|low|close|volume|oi(or empty)|provider|timeframe
        String[] parts = line.split("\\|", -1);
        if (parts.length != 11) {
            throw new IcebergQueryFailedException("Malformed ROW line from Iceberg query reader: " + line);
        }
        Long openInterest = parts[8].isEmpty() ? null : Long.valueOf(parts[8]);
        return new HistoricalCandleRow(
                Instant.ofEpochMilli(Long.parseLong(parts[1])),
                Instant.ofEpochMilli(Long.parseLong(parts[2])),
                new BigDecimal(parts[3]),
                new BigDecimal(parts[4]),
                new BigDecimal(parts[5]),
                new BigDecimal(parts[6]),
                Long.parseLong(parts[7]),
                openInterest,
                parts[9],
                parts[10]);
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
