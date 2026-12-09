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
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: invokes {@code
 * com.marketdata.datalake.job.IcebergRollingOptionHistoricalQueryReader} (flink-datalake module)
 * as a short-lived subprocess to read a bounded slice of {@code
 * historical.rolling_option_observations}, mirroring {@link IcebergHistoricalQueryClient}'s
 * architectural pattern (same jar, same subprocess invocation, same line-based stdout protocol,
 * same "throw rather than silently return empty/best-effort" failure posture) for the
 * rolling-option counterpart table.
 */
@Component
public class RollingOptionHistoricalQueryClient {

    private static final Logger log = LoggerFactory.getLogger(RollingOptionHistoricalQueryClient.class);
    private static final String QUERY_MAIN_CLASS =
            "com.marketdata.datalake.job.IcebergRollingOptionHistoricalQueryReader";
    private static final int EXPECTED_ROW_FIELDS = 27;

    private final String jarPath;
    private final long timeoutSeconds;

    public RollingOptionHistoricalQueryClient(
            @Value("${marketdata.historical.derivation.flink.jar-path:flink-datalake/target/flink-datalake-job.jar}") String jarPath,
            @Value("${marketdata.historical.query.timeout-seconds:30}") long timeoutSeconds
    ) {
        this.jarPath = jarPath;
        this.timeoutSeconds = timeoutSeconds;
    }

    public RollingOptionHistoricalQueryOutcome query(
            String rollingSeriesId, Instant from, Instant to, Long snapshotId, int maxRows
    ) {
        if (!Files.exists(Path.of(jarPath))) {
            throw new IcebergQueryFailedException(
                    "Iceberg query reader jar not found at " + jarPath + "; historical query infrastructure "
                            + "is not deployed in this environment.");
        }
        try {
            ProcessBuilder pb = new ProcessBuilder("java", "-cp", jarPath, QUERY_MAIN_CLASS);
            pb.environment().put("QUERY_ROLLING_SERIES_ID", rollingSeriesId);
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
                        "Iceberg rolling-option historical query timed out after " + timeoutSeconds + "s");
            }
            if (process.exitValue() != 0) {
                throw new IcebergQueryFailedException(
                        "Iceberg rolling-option historical query exited with code " + process.exitValue() + ": " + stderr);
            }
            return parse(stdout);
        } catch (IOException e) {
            throw new IcebergQueryFailedException(
                    "Failed to invoke Iceberg rolling-option historical query reader: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IcebergQueryFailedException(
                    "Interrupted while waiting for Iceberg rolling-option historical query reader", e);
        }
    }

    static RollingOptionHistoricalQueryOutcome parse(String stdout) {
        List<RollingOptionObservationRow> rows = new ArrayList<>();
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
        return new RollingOptionHistoricalQueryOutcome(rows, truncated, resolvedSnapshotId);
    }

    private static RollingOptionObservationRow parseRow(String line) {
        // ROW|recordId|rollingSeriesId|datasetCategory|sourceProvider|underlyingSecurityId|
        //     exchangeSegment|instrumentType|expiryFlag|expiryCode|strikeLabel|optionType|
        //     observationEpochMillis|open|high|low|close|volume|openInterest|actualStrike|
        //     underlyingSpot|impliedVolatility|sourceJobId|sourceChunkId|ingestedAtEpochMillis|
        //     schemaVersion|intervalMinutes
        String[] parts = line.split("\\|", -1);
        if (parts.length != EXPECTED_ROW_FIELDS) {
            throw new IcebergQueryFailedException("Malformed ROW line from Iceberg rolling-option query reader: " + line);
        }
        return new RollingOptionObservationRow(
                parts[1], parts[2], parts[3], parts[4], parts[5], parts[6], parts[7], parts[8],
                Integer.parseInt(parts[9]), parts[10], parts[11],
                Instant.ofEpochMilli(Long.parseLong(parts[12])),
                decimalOrNull(parts[13]), decimalOrNull(parts[14]), decimalOrNull(parts[15]), decimalOrNull(parts[16]),
                longOrNull(parts[17]), longOrNull(parts[18]),
                decimalOrNull(parts[19]), decimalOrNull(parts[20]), decimalOrNull(parts[21]),
                parts[22], parts[23],
                Instant.ofEpochMilli(Long.parseLong(parts[24])),
                Integer.parseInt(parts[25]), Integer.parseInt(parts[26]));
    }

    private static BigDecimal decimalOrNull(String value) {
        return value.isEmpty() ? null : new BigDecimal(value);
    }

    private static Long longOrNull(String value) {
        return value.isEmpty() ? null : Long.valueOf(value);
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
