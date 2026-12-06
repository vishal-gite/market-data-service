package com.marketdata.datalake.job;

import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Batch 5.6 "asynchronous Parquet export" entrypoint: another short-lived subprocess (same
 * architecture as {@link SnapshotInspector}/{@link IcebergHistoricalQueryReader}), invoked by
 * the main Spring module's {@code com.marketdata.historical.export.ParquetExportClient} to
 * materialize a bounded, snapshot-pinned slice of {@code historical.candles} as a Parquet file
 * in Garage (S3-compatible object storage) and produce a presigned download URL -- all without
 * adding Iceberg/Hadoop/Parquet/AWS-SDK dependencies to the Spring module's own classpath.
 *
 * <p>Reuses {@link IcebergHistoricalQueryReader#query} for the actual scan/filter/snapshot-pin
 * logic rather than re-implementing it (same canonical instrument id/timeframe/date-range/
 * snapshot scoping as the Batch 5.5 query API) -- the row cap it applies is this export's
 * bounded-memory control: at most {@code EXPORT_MAX_ROWS} rows are ever held in memory or
 * written to the output file, matching the mandate's "bounded-memory processing" requirement.</p>
 */
public final class ParquetExportWriter {

    private ParquetExportWriter() {
    }

    /** Export-local Parquet schema: identity + OHLCV/OI + provenance, no internal catalog fields. */
    static final Schema EXPORT_SCHEMA = new Schema(
            Types.NestedField.required(1, "canonical_instrument_id", Types.StringType.get()),
            Types.NestedField.required(2, "timeframe", Types.StringType.get()),
            Types.NestedField.required(3, "bucket_start_time", Types.LongType.get()),
            Types.NestedField.required(4, "bucket_end_time", Types.LongType.get()),
            Types.NestedField.required(5, "open", Types.DecimalType.of(18, 4)),
            Types.NestedField.required(6, "high", Types.DecimalType.of(18, 4)),
            Types.NestedField.required(7, "low", Types.DecimalType.of(18, 4)),
            Types.NestedField.required(8, "close", Types.DecimalType.of(18, 4)),
            Types.NestedField.required(9, "volume", Types.LongType.get()),
            Types.NestedField.optional(10, "open_interest", Types.LongType.get()),
            Types.NestedField.required(11, "provider", Types.StringType.get())
    );

    public static void main(String[] args) {
        Map<String, String> env = System.getenv();
        com.marketdata.datalake.iceberg.IcebergBootstrapConfig icebergConfig =
                com.marketdata.datalake.iceberg.IcebergBootstrapConfig.fromEnv(env);
        IcebergHistoricalQueryReader.QuerySpec querySpec = IcebergHistoricalQueryReader.QuerySpec.fromEnv(
                renameExportEnvToQueryEnv(env));
        ExportSpec exportSpec = ExportSpec.fromEnv(env);

        org.apache.iceberg.jdbc.JdbcCatalog catalog =
                com.marketdata.datalake.iceberg.IcebergCatalogBootstrap.createCatalog(icebergConfig);
        org.apache.iceberg.Table table = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of(
                com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema.NAMESPACE,
                com.marketdata.datalake.iceberg.HistoricalCandleIcebergSchema.TABLE_NAME));

        IcebergHistoricalQueryReader.QueryOutcome outcome = IcebergHistoricalQueryReader.query(table, querySpec);

        if (outcome.rows().isEmpty()) {
            // Iceberg's Parquet writer never materializes a physical file for a zero-row
            // appender (the underlying ParquetFileWriter is lazily opened on the first write),
            // so there is genuinely nothing to upload here -- report the empty result
            // explicitly rather than uploading/presigning a nonexistent/placeholder object.
            System.out.println("EXPORT_KEY=NONE");
            System.out.println("EXPORT_ROW_COUNT=0");
            System.out.println("EXPORT_SIZE_BYTES=0");
            System.out.println("EXPORT_TRUNCATED=false");
            System.out.println("EXPORT_SNAPSHOT_ID=" + (outcome.resolvedSnapshotId() == null ? "NONE" : outcome.resolvedSnapshotId()));
            System.out.println("EXPORT_PRESIGNED_URL=NONE");
            return;
        }

        Path localFile;
        long sizeBytes;
        try {
            localFile = writeParquet(outcome.rows(), querySpec.canonicalInstrumentId());
            sizeBytes = Files.size(localFile);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write export Parquet file", e);
        }

        try {
            S3Client s3 = buildS3Client(icebergConfig, exportSpec);
            s3.putObject(PutObjectRequest.builder()
                    .bucket(exportSpec.bucket())
                    .key(exportSpec.objectKey())
                    .build(), RequestBody.fromFile(localFile));

            String presignedUrl = presign(icebergConfig, exportSpec);

            System.out.println("EXPORT_KEY=" + exportSpec.objectKey());
            System.out.println("EXPORT_ROW_COUNT=" + outcome.rows().size());
            System.out.println("EXPORT_SIZE_BYTES=" + sizeBytes);
            System.out.println("EXPORT_TRUNCATED=" + outcome.truncated());
            System.out.println("EXPORT_SNAPSHOT_ID=" + (outcome.resolvedSnapshotId() == null ? "NONE" : outcome.resolvedSnapshotId()));
            System.out.println("EXPORT_PRESIGNED_URL=" + presignedUrl);
        } finally {
            try {
                Files.deleteIfExists(localFile);
            } catch (IOException ignored) {
                // best-effort temp-file cleanup; the OS temp directory will reclaim it eventually
            }
        }
    }

    static Path writeParquet(List<IcebergHistoricalQueryReader.QueryRow> rows, String canonicalInstrumentId) throws IOException {
        Path file = Files.createTempFile("export-" + canonicalInstrumentId.replaceAll("[^a-zA-Z0-9-]", "_") + "-", ".parquet");
        Files.deleteIfExists(file); // Parquet's OutputFile must create the file itself, not append to an existing empty one
        OutputFile outputFile = org.apache.iceberg.Files.localOutput(file.toFile());
        try (FileAppender<Record> appender = Parquet.write(outputFile)
                .schema(EXPORT_SCHEMA)
                .createWriterFunc(messageType -> GenericParquetWriter.create(EXPORT_SCHEMA, messageType))
                .build()) {
            for (IcebergHistoricalQueryReader.QueryRow row : rows) {
                Record record = GenericRecord.create(EXPORT_SCHEMA);
                record.setField("canonical_instrument_id", canonicalInstrumentId);
                record.setField("timeframe", row.timeframe());
                record.setField("bucket_start_time", row.bucketStartEpochMillis());
                record.setField("bucket_end_time", row.bucketEndEpochMillis());
                record.setField("open", row.open());
                record.setField("high", row.high());
                record.setField("low", row.low());
                record.setField("close", row.close());
                record.setField("volume", row.volume());
                record.setField("open_interest", row.openInterest());
                record.setField("provider", row.provider());
                appender.add(record);
            }
        }
        return file;
    }

    private static S3Client buildS3Client(
            com.marketdata.datalake.iceberg.IcebergBootstrapConfig icebergConfig, ExportSpec exportSpec) {
        return S3Client.builder()
                .endpointOverride(URI.create(icebergConfig.s3Endpoint()))
                .region(Region.of("garage-local"))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(icebergConfig.s3AccessKey(), icebergConfig.s3SecretKey())))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .build();
    }

    private static String presign(
            com.marketdata.datalake.iceberg.IcebergBootstrapConfig icebergConfig, ExportSpec exportSpec) {
        try (S3Presigner presigner = S3Presigner.builder()
                .endpointOverride(URI.create(icebergConfig.s3Endpoint()))
                .region(Region.of("garage-local"))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(icebergConfig.s3AccessKey(), icebergConfig.s3SecretKey())))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .build()) {
            GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                    .bucket(exportSpec.bucket())
                    .key(exportSpec.objectKey())
                    .build();
            GetObjectPresignRequest presignRequest = GetObjectPresignRequest.builder()
                    .signatureDuration(Duration.ofMinutes(exportSpec.presignExpiryMinutes()))
                    .getObjectRequest(getObjectRequest)
                    .build();
            PresignedGetObjectRequest presigned = presigner.presignGetObject(presignRequest);
            return presigned.url().toString();
        }
    }

    /** {@code IcebergHistoricalQueryReader.QuerySpec.fromEnv} expects {@code QUERY_*} keys; the
     * export subprocess is invoked with {@code EXPORT_*} keys for its own spec, so this remaps
     * the shared scoping fields rather than duplicating the parsing logic. */
    private static Map<String, String> renameExportEnvToQueryEnv(Map<String, String> env) {
        java.util.Map<String, String> remapped = new java.util.HashMap<>();
        putIfPresent(env, remapped, "EXPORT_CANONICAL_INSTRUMENT_ID", "QUERY_CANONICAL_INSTRUMENT_ID");
        putIfPresent(env, remapped, "EXPORT_TIMEFRAME", "QUERY_TIMEFRAME");
        putIfPresent(env, remapped, "EXPORT_FROM", "QUERY_FROM");
        putIfPresent(env, remapped, "EXPORT_TO", "QUERY_TO");
        putIfPresent(env, remapped, "EXPORT_SNAPSHOT_ID", "QUERY_SNAPSHOT_ID");
        putIfPresent(env, remapped, "EXPORT_MAX_ROWS", "QUERY_MAX_ROWS");
        putIfPresent(env, remapped, "EXPORT_PROVIDER", "QUERY_PROVIDER");
        return remapped;
    }

    private static void putIfPresent(Map<String, String> src, Map<String, String> dst, String srcKey, String dstKey) {
        String value = src.get(srcKey);
        if (value != null) {
            dst.put(dstKey, value);
        }
    }

    /** Export-specific (object-storage destination + presign expiry) configuration. */
    public record ExportSpec(String bucket, String objectKey, long presignExpiryMinutes) {
        public static ExportSpec fromEnv(Map<String, String> env) {
            String expiryRaw = env.get("EXPORT_PRESIGN_EXPIRY_MINUTES");
            long expiry = (expiryRaw == null || expiryRaw.isBlank()) ? 60 : Long.parseLong(expiryRaw);
            return new ExportSpec(require(env, "EXPORT_S3_BUCKET"), require(env, "EXPORT_S3_KEY"), expiry);
        }

        private static String require(Map<String, String> env, String key) {
            String value = env.get(key);
            if (value == null || value.isBlank()) {
                throw new IllegalStateException("Missing required configuration: " + key);
            }
            return value;
        }
    }
}
