package com.marketdata.datalake.job;

import com.marketdata.datalake.iceberg.IcebergBootstrapConfig;
import com.marketdata.datalake.iceberg.IcebergCatalogBootstrap;
import com.marketdata.datalake.iceberg.RollingOptionIcebergSchema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: bounded Iceberg query API entrypoint for {@code
 * historical.rolling_option_observations}, the rolling-option counterpart of {@link
 * IcebergHistoricalQueryReader}. Same Flink-free subprocess architectural pattern (invoked by
 * {@code com.marketdata.historical.query.RollingOptionIcebergQueryClient} in the main Spring
 * module), same line-based output protocol, same "never silently substitute data" posture.
 *
 * <p>Deliberately <strong>not</strong> revision-pinned the way the candle reader is: no {@code
 * ResearchDatasetRevision}-equivalent publication/pinning concept exists for rolling-option
 * data (see KI-59's own reasoning for why introducing one is out of scope here -- it is a
 * substantial new capability, not a small fix). This reader always resolves the table's current
 * snapshot unless the caller supplies an explicit snapshot id, matching the candle reader's own
 * "non-revision-pinned/live exploratory queries" behavior -- it is a bounded, snapshot-aware read
 * path, not a dataset/revision-publication framework.</p>
 *
 * <p>The scan is narrowed by an Iceberg {@link org.apache.iceberg.expressions.Expression} on
 * {@code rolling_series_id} (the series' full deterministic identity -- see {@code
 * RollingOptionIdentity} in the main module), then exactly filtered in-memory on {@code
 * observation_time}, mirroring the candle reader's Expression-then-in-memory-exactness pattern.
 * Unlike the candle table, no cross-provider/duplicate-row authoritative-selection step is
 * applied here: {@code RollingOptionArchiveJob}'s Flink sink is plain append-only (see KI-58),
 * and a rolling series has no equivalent "equality key" dedup step to reuse on the read side --
 * this reader returns every matched row as archived, verbatim.</p>
 *
 * <p>Output is deliberately line-based, not JSON (same rationale as {@link
 * IcebergHistoricalQueryReader}/{@link SnapshotInspector}): one {@code ROW|...} line per
 * observation (ascending {@code observation_time} order, deterministic), followed by {@code
 * COUNT=}, {@code TRUNCATED=} and {@code SNAPSHOT_ID=} summary lines.</p>
 */
public final class IcebergRollingOptionHistoricalQueryReader {

    private IcebergRollingOptionHistoricalQueryReader() {
    }

    public static void main(String[] args) {
        Map<String, String> env = System.getenv();
        IcebergBootstrapConfig icebergConfig = IcebergBootstrapConfig.fromEnv(env);
        QuerySpec spec = QuerySpec.fromEnv(env);

        JdbcCatalog catalog = IcebergCatalogBootstrap.createCatalog(icebergConfig);
        Table table = catalog.loadTable(TableIdentifier.of(
                RollingOptionIcebergSchema.NAMESPACE, RollingOptionIcebergSchema.TABLE_NAME));

        QueryOutcome outcome = query(table, spec);
        for (QueryRow row : outcome.rows()) {
            System.out.println("ROW|" + row.recordId() + "|" + row.rollingSeriesId() + "|" + row.datasetCategory()
                    + "|" + row.sourceProvider() + "|" + row.underlyingSecurityId() + "|" + row.exchangeSegment()
                    + "|" + row.instrumentType() + "|" + row.expiryFlag() + "|" + row.expiryCode()
                    + "|" + row.strikeLabel() + "|" + row.optionType() + "|" + row.observationEpochMillis()
                    + "|" + nullable(row.open()) + "|" + nullable(row.high()) + "|" + nullable(row.low())
                    + "|" + nullable(row.close()) + "|" + nullable(row.volume()) + "|" + nullable(row.openInterest())
                    + "|" + nullable(row.actualStrike()) + "|" + nullable(row.underlyingSpot())
                    + "|" + nullable(row.impliedVolatility()) + "|" + row.sourceJobId() + "|" + row.sourceChunkId()
                    + "|" + row.ingestedAtEpochMillis() + "|" + row.schemaVersion() + "|" + row.intervalMinutes());
        }
        System.out.println("COUNT=" + outcome.rows().size());
        System.out.println("TRUNCATED=" + outcome.truncated());
        System.out.println("SNAPSHOT_ID=" + (outcome.resolvedSnapshotId() == null ? "NONE" : outcome.resolvedSnapshotId()));
    }

    private static String nullable(Object value) {
        return value == null ? "" : value.toString();
    }

    /** Extracted for direct unit testing without a subprocess or a built jar. */
    public static QueryOutcome query(Table table, QuerySpec spec) {
        // Part 5 (Prompt 5 of 5) / D2: same bucket_start_time pushdown fix applied to
        // IcebergHistoricalQueryReader -- push the requested [from, to) range down as a genuine
        // Iceberg Expression on observation_time (raw microseconds-since-epoch long, bound
        // directly against the TimestampType column by Iceberg's Literal#to conversion) so
        // file/manifest-level column-stats pruning narrows the scan instead of reading every
        // file for the series regardless of how far outside the range its rows fall. The exact
        // in-memory check below remains the correctness backstop.
        long fromMicros = Math.multiplyExact(spec.from().toEpochMilli(), 1000L);
        long toMicros = Math.multiplyExact(spec.to().toEpochMilli(), 1000L);
        org.apache.iceberg.expressions.Expression filter = Expressions.and(
                Expressions.equal("rolling_series_id", spec.rollingSeriesId()),
                Expressions.and(
                        Expressions.greaterThanOrEqual("observation_time", fromMicros),
                        Expressions.lessThan("observation_time", toMicros)));

        IcebergGenerics.ScanBuilder scanBuilder = IcebergGenerics.read(table).where(filter);
        Long resolvedSnapshotId = spec.snapshotId();
        if (resolvedSnapshotId != null) {
            scanBuilder = scanBuilder.useSnapshot(resolvedSnapshotId);
        } else if (table.currentSnapshot() != null) {
            resolvedSnapshotId = table.currentSnapshot().snapshotId();
        }

        List<QueryRow> matched = new ArrayList<>();
        boolean truncated = false;
        try (CloseableIterable<Record> scanned = scanBuilder.build()) {
            for (Record row : scanned) {
                OffsetDateTime observationTime = (OffsetDateTime) row.getField("observation_time");
                Instant instant = observationTime.toInstant();
                if (instant.isBefore(spec.from()) || !instant.isBefore(spec.to())) {
                    continue;
                }
                matched.add(toQueryRow(row));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to scan rolling-option observations for " + spec, e);
        }

        matched.sort(Comparator.comparingLong(QueryRow::observationEpochMillis));
        if (matched.size() > spec.maxRows()) {
            matched = new ArrayList<>(matched.subList(0, spec.maxRows()));
            truncated = true;
        }
        return new QueryOutcome(matched, truncated, resolvedSnapshotId);
    }

    private static QueryRow toQueryRow(Record row) {
        OffsetDateTime observationTime = (OffsetDateTime) row.getField("observation_time");
        OffsetDateTime ingestedAt = (OffsetDateTime) row.getField("ingested_at");
        return new QueryRow(
                (String) row.getField("record_id"),
                (String) row.getField("rolling_series_id"),
                (String) row.getField("dataset_category"),
                (String) row.getField("source_provider"),
                (String) row.getField("underlying_security_id"),
                (String) row.getField("exchange_segment"),
                (String) row.getField("instrument_type"),
                (String) row.getField("expiry_flag"),
                (Integer) row.getField("expiry_code"),
                (String) row.getField("strike_label"),
                (String) row.getField("option_type"),
                observationTime.toInstant().toEpochMilli(),
                (BigDecimal) row.getField("open"),
                (BigDecimal) row.getField("high"),
                (BigDecimal) row.getField("low"),
                (BigDecimal) row.getField("close"),
                (Long) row.getField("volume"),
                (Long) row.getField("open_interest"),
                (BigDecimal) row.getField("actual_strike"),
                (BigDecimal) row.getField("underlying_spot"),
                (BigDecimal) row.getField("implied_volatility"),
                (String) row.getField("source_job_id"),
                (String) row.getField("source_chunk_id"),
                ingestedAt.toInstant().toEpochMilli(),
                (Integer) row.getField("schema_version"),
                (Integer) row.getField("interval_minutes"));
    }

    /** Immutable scan scope parsed from env vars (subprocess) or built directly (tests). */
    public record QuerySpec(
            String rollingSeriesId, Instant from, Instant to, Long snapshotId, int maxRows
    ) {
        public static QuerySpec fromEnv(Map<String, String> env) {
            String snapshotRaw = env.get("QUERY_SNAPSHOT_ID");
            Long snapshotId = (snapshotRaw == null || snapshotRaw.isBlank() || "LATEST".equals(snapshotRaw))
                    ? null : Long.parseLong(snapshotRaw);
            String maxRowsRaw = env.get("QUERY_MAX_ROWS");
            int maxRows = (maxRowsRaw == null || maxRowsRaw.isBlank()) ? 5000 : Integer.parseInt(maxRowsRaw);
            return new QuerySpec(
                    require(env, "QUERY_ROLLING_SERIES_ID"),
                    Instant.parse(require(env, "QUERY_FROM")),
                    Instant.parse(require(env, "QUERY_TO")),
                    snapshotId,
                    maxRows);
        }

        private static String require(Map<String, String> env, String key) {
            String value = env.get(key);
            if (value == null || value.isBlank()) {
                throw new IllegalStateException("Missing required configuration: " + key);
            }
            return value;
        }
    }

    public record QueryRow(
            String recordId, String rollingSeriesId, String datasetCategory, String sourceProvider,
            String underlyingSecurityId, String exchangeSegment, String instrumentType, String expiryFlag,
            int expiryCode, String strikeLabel, String optionType, long observationEpochMillis,
            BigDecimal open, BigDecimal high, BigDecimal low, BigDecimal close, Long volume, Long openInterest,
            BigDecimal actualStrike, BigDecimal underlyingSpot, BigDecimal impliedVolatility,
            String sourceJobId, String sourceChunkId, long ingestedAtEpochMillis, int schemaVersion,
            int intervalMinutes
    ) {
    }

    public record QueryOutcome(List<QueryRow> rows, boolean truncated, Long resolvedSnapshotId) {
    }
}
