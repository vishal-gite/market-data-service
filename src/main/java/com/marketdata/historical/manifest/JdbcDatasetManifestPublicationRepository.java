package com.marketdata.historical.manifest;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC-backed {@link DatasetManifestPublicationRepository}, following the same
 * {@code NamedParameterJdbcTemplate} + explicit {@code RowMapper} conventions used by {@code
 * JdbcCoverageLedgerRepository}. Backs the {@code dataset_manifest_publications} outbox table
 * (migration {@code V18__dataset_manifest_publications.sql}).
 */
@Repository
public class JdbcDatasetManifestPublicationRepository implements DatasetManifestPublicationRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcDatasetManifestPublicationRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public Optional<DatasetManifestPublicationRecord> find(
            UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus
    ) {
        String sql = """
            SELECT job_id, dataset_version, completeness_status, dataset_id, status,
                   attempt_count, last_error, created_at, updated_at, dataset_ready_published
            FROM dataset_manifest_publications
            WHERE job_id = :jobId AND dataset_version = :datasetVersion AND completeness_status = :status
            """;
        MapSqlParameterSource params = identityParams(jobId, datasetVersion, completenessStatus);
        List<DatasetManifestPublicationRecord> results = jdbcTemplate.query(sql, params, ROW_MAPPER);
        return results.stream().findFirst();
    }

    @Override
    public void recordAttempt(
            UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus, String datasetId
    ) {
        String sql = """
            INSERT INTO dataset_manifest_publications (
                job_id, dataset_version, completeness_status, dataset_id, status, attempt_count,
                last_error, created_at, updated_at
            ) VALUES (
                :jobId, :datasetVersion, :status, :datasetId, 'PENDING', 1, NULL, now(), now()
            )
            ON CONFLICT (job_id, dataset_version, completeness_status) DO UPDATE SET
                attempt_count = dataset_manifest_publications.attempt_count + 1,
                status = CASE WHEN dataset_manifest_publications.status = 'PUBLISHED'
                              THEN dataset_manifest_publications.status ELSE 'PENDING' END,
                dataset_id = EXCLUDED.dataset_id,
                updated_at = now()
            """;
        MapSqlParameterSource params = identityParams(jobId, datasetVersion, completenessStatus)
                .addValue("datasetId", datasetId);
        jdbcTemplate.update(sql, params);
    }

    @Override
    public void markPublished(UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus) {
        String sql = """
            UPDATE dataset_manifest_publications
            SET status = 'PUBLISHED', last_error = NULL, updated_at = now()
            WHERE job_id = :jobId AND dataset_version = :datasetVersion AND completeness_status = :status
            """;
        jdbcTemplate.update(sql, identityParams(jobId, datasetVersion, completenessStatus));
    }

    @Override
    public void markFailed(
            UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus, String error
    ) {
        String sql = """
            UPDATE dataset_manifest_publications
            SET status = 'FAILED', last_error = :error, updated_at = now()
            WHERE job_id = :jobId AND dataset_version = :datasetVersion AND completeness_status = :status
              AND status <> 'PUBLISHED'
            """;
        MapSqlParameterSource params = identityParams(jobId, datasetVersion, completenessStatus)
                .addValue("error", truncate(error));
        jdbcTemplate.update(sql, params);
    }

    @Override
    public List<DatasetManifestPublicationRecord> findRetryable(int maxAttempts, Instant olderThan) {
        String sql = """
            SELECT job_id, dataset_version, completeness_status, dataset_id, status,
                   attempt_count, last_error, created_at, updated_at, dataset_ready_published
            FROM dataset_manifest_publications
            WHERE status IN ('PENDING', 'FAILED')
              AND attempt_count < :maxAttempts
              AND updated_at < :olderThan
            ORDER BY updated_at
            """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("maxAttempts", maxAttempts)
                .addValue("olderThan", Timestamp.from(olderThan));
        return jdbcTemplate.query(sql, params, ROW_MAPPER);
    }

    @Override
    public List<DatasetManifestPublicationRecord> findPublishedAwaitingDatasetReady() {
        String sql = """
            SELECT job_id, dataset_version, completeness_status, dataset_id, status,
                   attempt_count, last_error, created_at, updated_at, dataset_ready_published
            FROM dataset_manifest_publications
            WHERE status = 'PUBLISHED' AND completeness_status = 'COMPLETE' AND dataset_ready_published = false
            ORDER BY updated_at
            """;
        return jdbcTemplate.query(sql, Map.of(), ROW_MAPPER);
    }

    @Override
    public void markDatasetReadyPublished(UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus) {
        String sql = """
            UPDATE dataset_manifest_publications
            SET dataset_ready_published = true, updated_at = now()
            WHERE job_id = :jobId AND dataset_version = :datasetVersion AND completeness_status = :status
            """;
        jdbcTemplate.update(sql, identityParams(jobId, datasetVersion, completenessStatus));
    }

    private static MapSqlParameterSource identityParams(
            UUID jobId, int datasetVersion, DatasetCompletenessStatus completenessStatus
    ) {
        return new MapSqlParameterSource()
                .addValue("jobId", jobId, Types.OTHER)
                .addValue("datasetVersion", datasetVersion)
                .addValue("status", completenessStatus.name());
    }

    private static String truncate(String error) {
        if (error == null) {
            return null;
        }
        return error.length() > 2000 ? error.substring(0, 2000) : error;
    }

    private static final RowMapper<DatasetManifestPublicationRecord> ROW_MAPPER = new RowMapper<>() {
        @Override
        public DatasetManifestPublicationRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
            return new DatasetManifestPublicationRecord(
                    (UUID) rs.getObject("job_id"),
                    rs.getInt("dataset_version"),
                    DatasetCompletenessStatus.valueOf(rs.getString("completeness_status")),
                    rs.getString("dataset_id"),
                    DatasetManifestPublicationStatus.valueOf(rs.getString("status")),
                    rs.getInt("attempt_count"),
                    rs.getString("last_error"),
                    rs.getTimestamp("created_at").toInstant(),
                    rs.getTimestamp("updated_at").toInstant(),
                    rs.getBoolean("dataset_ready_published")
            );
        }
    };
}
