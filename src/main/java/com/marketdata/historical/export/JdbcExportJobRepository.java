package com.marketdata.historical.export;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC-backed {@link ExportJobRepository}. Backs {@code export_jobs} (migration {@code
 * V29__export_jobs.sql}); mirrors {@code JdbcDatasetProcessingJobRepository}'s insert-with-
 * dedup / guarded-transition conventions.
 */
@Repository
public class JdbcExportJobRepository implements ExportJobRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcExportJobRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public ExportJob insertPending(
            UUID researchDatasetId, UUID researchDatasetRevisionId, UUID canonicalInstrumentId,
            String timeframe, Instant fromTime, Instant toTime, String idempotencyKey) {
        UUID id = UUID.randomUUID();
        String sql = """
            INSERT INTO export_jobs (id, research_dataset_id, research_dataset_revision_id,
                canonical_instrument_id, timeframe, from_time, to_time, status, idempotency_key)
            VALUES (:id, :researchDatasetId, :researchDatasetRevisionId, :canonicalInstrumentId,
                :timeframe, :fromTime, :toTime, 'PENDING', :idempotencyKey)
            ON CONFLICT (idempotency_key) DO NOTHING
            """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("researchDatasetId", researchDatasetId, Types.OTHER)
                .addValue("researchDatasetRevisionId", researchDatasetRevisionId, Types.OTHER)
                .addValue("canonicalInstrumentId", canonicalInstrumentId, Types.OTHER)
                .addValue("timeframe", timeframe)
                .addValue("fromTime", Timestamp.from(fromTime))
                .addValue("toTime", Timestamp.from(toTime))
                .addValue("idempotencyKey", idempotencyKey));
        return findByIdempotencyKey(idempotencyKey)
                .orElseThrow(() -> new IllegalStateException("export_jobs row missing after insert"));
    }

    @Override
    public Optional<ExportJob> findByIdempotencyKey(String idempotencyKey) {
        String sql = SELECT_COLUMNS + " WHERE idempotency_key = :idempotencyKey";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("idempotencyKey", idempotencyKey), ROW_MAPPER)
                .stream().findFirst();
    }

    @Override
    public Optional<ExportJob> findById(UUID id) {
        String sql = SELECT_COLUMNS + " WHERE id = :id";
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER), ROW_MAPPER)
                .stream().findFirst();
    }

    @Override
    public boolean markRunning(UUID id) {
        String sql = """
            UPDATE export_jobs
            SET status = 'RUNNING', started_at = now(), completed_at = NULL, failure_reason = NULL
            WHERE id = :id AND status IN ('PENDING', 'FAILED')
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER));
        return rows > 0;
    }

    @Override
    public boolean markCompleted(
            UUID id, String objectKey, Long resolvedSnapshotId, long rowCount, long sizeBytes,
            boolean truncated, String downloadUrl, Instant downloadUrlExpiresAt) {
        String sql = """
            UPDATE export_jobs
            SET status = 'COMPLETED', completed_at = now(), object_key = :objectKey,
                resolved_snapshot_id = :resolvedSnapshotId, row_count = :rowCount, size_bytes = :sizeBytes,
                truncated = :truncated, download_url = :downloadUrl, download_url_expires_at = :downloadUrlExpiresAt
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("objectKey", objectKey)
                .addValue("resolvedSnapshotId", resolvedSnapshotId, Types.BIGINT)
                .addValue("rowCount", rowCount)
                .addValue("sizeBytes", sizeBytes)
                .addValue("truncated", truncated)
                .addValue("downloadUrl", downloadUrl)
                .addValue("downloadUrlExpiresAt", downloadUrlExpiresAt == null ? null : Timestamp.from(downloadUrlExpiresAt), Types.TIMESTAMP));
        return rows > 0;
    }

    @Override
    public boolean markFailed(UUID id, String failureReason) {
        String sql = """
            UPDATE export_jobs SET status = 'FAILED', completed_at = now(), failure_reason = :failureReason
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("failureReason", failureReason));
        return rows > 0;
    }

    @Override
    public List<ExportJob> findStuckRunning(Instant olderThan) {
        String sql = SELECT_COLUMNS + " WHERE status = 'RUNNING' AND started_at < :olderThan";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("olderThan", Timestamp.from(olderThan)), ROW_MAPPER);
    }

    private static final String SELECT_COLUMNS = """
        SELECT id, research_dataset_id, research_dataset_revision_id, canonical_instrument_id, timeframe,
            from_time, to_time, status, idempotency_key, object_key, resolved_snapshot_id, row_count,
            size_bytes, truncated, download_url, download_url_expires_at, failure_reason,
            created_at, started_at, completed_at
        FROM export_jobs
        """;

    private static final RowMapper<ExportJob> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        Timestamp startedAt = rs.getTimestamp("started_at");
        Timestamp completedAt = rs.getTimestamp("completed_at");
        Timestamp downloadUrlExpiresAt = rs.getTimestamp("download_url_expires_at");
        long resolvedSnapshotId = rs.getLong("resolved_snapshot_id");
        boolean resolvedSnapshotIdNull = rs.wasNull();
        long rowCount = rs.getLong("row_count");
        boolean rowCountNull = rs.wasNull();
        long sizeBytes = rs.getLong("size_bytes");
        boolean sizeBytesNull = rs.wasNull();
        boolean truncated = rs.getBoolean("truncated");
        boolean truncatedNull = rs.wasNull();
        return new ExportJob(
                (UUID) rs.getObject("id"),
                (UUID) rs.getObject("research_dataset_id"),
                (UUID) rs.getObject("research_dataset_revision_id"),
                (UUID) rs.getObject("canonical_instrument_id"),
                rs.getString("timeframe"),
                rs.getTimestamp("from_time").toInstant(),
                rs.getTimestamp("to_time").toInstant(),
                ExportJobStatus.valueOf(rs.getString("status")),
                rs.getString("idempotency_key"),
                rs.getString("object_key"),
                resolvedSnapshotIdNull ? null : resolvedSnapshotId,
                rowCountNull ? null : rowCount,
                sizeBytesNull ? null : sizeBytes,
                truncatedNull ? null : truncated,
                rs.getString("download_url"),
                downloadUrlExpiresAt == null ? null : downloadUrlExpiresAt.toInstant(),
                rs.getString("failure_reason"),
                rs.getTimestamp("created_at").toInstant(),
                startedAt == null ? null : startedAt.toInstant(),
                completedAt == null ? null : completedAt.toInstant()
        );
    };
}
