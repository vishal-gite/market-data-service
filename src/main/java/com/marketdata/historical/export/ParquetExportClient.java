package com.marketdata.historical.export;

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
import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * Invokes {@code com.marketdata.datalake.job.ParquetExportWriter} (flink-datalake module) as a
 * short-lived subprocess to materialize a bounded, snapshot-pinned Parquet export in Garage and
 * produce a presigned download URL — same architectural pattern (and same jar) as {@link
 * com.marketdata.historical.query.IcebergHistoricalQueryClient}.
 */
@Component
public class ParquetExportClient {

    private static final Logger log = LoggerFactory.getLogger(ParquetExportClient.class);
    private static final String EXPORT_MAIN_CLASS = "com.marketdata.datalake.job.ParquetExportWriter";

    private final String jarPath;
    private final long timeoutSeconds;
    private final String bucket;
    private final long presignExpiryMinutes;

    public ParquetExportClient(
            @Value("${marketdata.historical.derivation.flink.jar-path:flink-datalake/target/flink-datalake-job.jar}") String jarPath,
            @Value("${marketdata.historical.export.timeout-seconds:120}") long timeoutSeconds,
            @Value("${marketdata.historical.export.s3-bucket:market-data-lake}") String bucket,
            @Value("${marketdata.historical.export.presign-expiry-minutes:60}") long presignExpiryMinutes
    ) {
        this.jarPath = jarPath;
        this.timeoutSeconds = timeoutSeconds;
        this.bucket = bucket;
        this.presignExpiryMinutes = presignExpiryMinutes;
    }

    public ParquetExportOutcome export(
            String canonicalInstrumentId, String timeframe, Instant from, Instant to,
            Long snapshotId, int maxRows, String objectKey
    ) {
        if (!Files.exists(Path.of(jarPath))) {
            throw new ParquetExportFailedException(
                    "Parquet export writer jar not found at " + jarPath + "; export infrastructure "
                            + "is not deployed in this environment.");
        }
        try {
            ProcessBuilder pb = new ProcessBuilder("java", "-cp", jarPath, EXPORT_MAIN_CLASS);
            pb.environment().put("EXPORT_CANONICAL_INSTRUMENT_ID", canonicalInstrumentId);
            pb.environment().put("EXPORT_TIMEFRAME", timeframe);
            pb.environment().put("EXPORT_FROM", from.toString());
            pb.environment().put("EXPORT_TO", to.toString());
            pb.environment().put("EXPORT_SNAPSHOT_ID", snapshotId == null ? "LATEST" : String.valueOf(snapshotId));
            pb.environment().put("EXPORT_MAX_ROWS", String.valueOf(maxRows));
            pb.environment().put("EXPORT_S3_BUCKET", bucket);
            pb.environment().put("EXPORT_S3_KEY", objectKey);
            pb.environment().put("EXPORT_PRESIGN_EXPIRY_MINUTES", String.valueOf(presignExpiryMinutes));
            pb.redirectErrorStream(false);

            Process process = pb.start();
            String stdout = readFully(process.getInputStream());
            String stderr = readFully(process.getErrorStream());
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                throw new ParquetExportFailedException(
                        "Parquet export timed out after " + timeoutSeconds + "s");
            }
            if (process.exitValue() != 0) {
                throw new ParquetExportFailedException(
                        "Parquet export exited with code " + process.exitValue() + ": " + stderr);
            }
            return parse(stdout);
        } catch (IOException e) {
            throw new ParquetExportFailedException("Failed to invoke Parquet export writer: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ParquetExportFailedException("Interrupted while waiting for Parquet export writer", e);
        }
    }

    static ParquetExportOutcome parse(String stdout) {
        String key = null;
        long rowCount = 0;
        long sizeBytes = 0;
        boolean truncated = false;
        Long resolvedSnapshotId = null;
        String presignedUrl = null;
        for (String line : stdout.lines().toList()) {
            String trimmed = line.trim();
            if (trimmed.startsWith("EXPORT_KEY=")) {
                String value = trimmed.substring("EXPORT_KEY=".length());
                key = "NONE".equals(value) ? null : value;
            } else if (trimmed.startsWith("EXPORT_ROW_COUNT=")) {
                rowCount = Long.parseLong(trimmed.substring("EXPORT_ROW_COUNT=".length()));
            } else if (trimmed.startsWith("EXPORT_SIZE_BYTES=")) {
                sizeBytes = Long.parseLong(trimmed.substring("EXPORT_SIZE_BYTES=".length()));
            } else if (trimmed.startsWith("EXPORT_TRUNCATED=")) {
                truncated = Boolean.parseBoolean(trimmed.substring("EXPORT_TRUNCATED=".length()));
            } else if (trimmed.startsWith("EXPORT_SNAPSHOT_ID=")) {
                String value = trimmed.substring("EXPORT_SNAPSHOT_ID=".length());
                resolvedSnapshotId = "NONE".equals(value) ? null : Long.parseLong(value);
            } else if (trimmed.startsWith("EXPORT_PRESIGNED_URL=")) {
                String value = trimmed.substring("EXPORT_PRESIGNED_URL=".length());
                presignedUrl = "NONE".equals(value) ? null : value;
            }
        }
        if (key == null && rowCount == 0) {
            log.info("ParquetExportClient: subprocess reported a genuinely empty export result");
        }
        return new ParquetExportOutcome(key, rowCount, sizeBytes, truncated, resolvedSnapshotId, presignedUrl);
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
