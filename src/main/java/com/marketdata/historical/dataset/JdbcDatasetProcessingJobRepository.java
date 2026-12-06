package com.marketdata.historical.dataset;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC-backed {@link DatasetProcessingJobRepository}. Backs {@code dataset_processing_jobs}
 * (migration {@code V20__dataset_processing_jobs.sql}). Job failure is persisted independently
 * of any ingestion ({@code historical_backfill_jobs}) job status — see
 * {@code docs/service-1-phase5/FLINK_EXECUTION_AND_RECOVERY.md}.
 */
@Repository
public class JdbcDatasetProcessingJobRepository implements DatasetProcessingJobRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcDatasetProcessingJobRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public DatasetProcessingJob insertRunning(ProcessingJobType jobType, UUID researchDatasetId,
            String idempotencyKey) {
        UUID id = UUID.randomUUID();
        String sql = """
            INSERT INTO dataset_processing_jobs (id, job_type, research_dataset_id, status, idempotency_key, started_at)
            VALUES (:id, :jobType, :researchDatasetId, 'RUNNING', :idempotencyKey, now())
            ON CONFLICT (idempotency_key) DO NOTHING
            """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("jobType", jobType.name())
                .addValue("researchDatasetId", researchDatasetId, Types.OTHER)
                .addValue("idempotencyKey", idempotencyKey));
        return findByIdempotencyKey(idempotencyKey)
                .orElseThrow(() -> new IllegalStateException("dataset_processing_jobs row missing after insert"));
    }

    @Override
    public Optional<DatasetProcessingJob> findByIdempotencyKey(String idempotencyKey) {
        String sql = SELECT_COLUMNS + " WHERE idempotency_key = :idempotencyKey";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("idempotencyKey", idempotencyKey), ROW_MAPPER)
                .stream().findFirst();
    }

    @Override
    public Optional<DatasetProcessingJob> findById(UUID id) {
        String sql = SELECT_COLUMNS + " WHERE id = :id";
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER), ROW_MAPPER)
                .stream().findFirst();
    }

    @Override
    public DatasetProcessingJob resetToRunning(UUID id) {
        String sql = """
            UPDATE dataset_processing_jobs
            SET status = 'RUNNING', started_at = now(), completed_at = NULL, failure_reason = NULL
            WHERE id = :id AND status = 'FAILED'
            """;
        jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER));
        return findById(id).orElseThrow(() -> new IllegalArgumentException("No dataset_processing_jobs row for id " + id));
    }

    @Override
    public boolean markCompleted(UUID id) {
        String sql = """
            UPDATE dataset_processing_jobs SET status = 'COMPLETED', completed_at = now()
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER));
        return rows > 0;
    }

    @Override
    public boolean markFailed(UUID id, String failureReason) {
        String sql = """
            UPDATE dataset_processing_jobs SET status = 'FAILED', completed_at = now(), failure_reason = :failureReason
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("failureReason", failureReason));
        return rows > 0;
    }

    @Override
    public boolean recordFlinkJobId(UUID id, String flinkJobId) {
        String sql = """
            UPDATE dataset_processing_jobs SET flink_job_id = :flinkJobId
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("flinkJobId", flinkJobId));
        return rows > 0;
    }

    @Override
    public boolean recordProducedSnapshot(UUID id, long snapshotId) {
        String sql = """
            UPDATE dataset_processing_jobs SET produced_iceberg_snapshot_id = :snapshotId
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("snapshotId", snapshotId));
        return rows > 0;
    }

    @Override
    public boolean recordPreSubmissionSnapshot(UUID id, Long snapshotId) {
        String sql = """
            UPDATE dataset_processing_jobs SET pre_submission_iceberg_snapshot_id = :snapshotId
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("snapshotId", snapshotId, Types.BIGINT));
        return rows > 0;
    }

    @Override
    public boolean recordResultsFile(UUID id, int expectedTaskCount, String resultsFilePath) {
        String sql = """
            UPDATE dataset_processing_jobs SET expected_task_count = :expectedTaskCount, results_file_path = :resultsFilePath
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("expectedTaskCount", expectedTaskCount)
                .addValue("resultsFilePath", resultsFilePath));
        return rows > 0;
    }

    @Override
    public boolean recordSubmissionAttempted(UUID id) {
        String sql = """
            UPDATE dataset_processing_jobs SET submission_attempted_at = now()
            WHERE id = :id AND status = 'RUNNING'
            """;
        int rows = jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER));
        return rows > 0;
    }

    @Override
    public java.util.List<DatasetProcessingJob> findRunningWithFlinkJobId(ProcessingJobType jobType) {
        String sql = SELECT_COLUMNS + " WHERE job_type = :jobType AND status = 'RUNNING' AND flink_job_id IS NOT NULL";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("jobType", jobType.name()), ROW_MAPPER);
    }

    @Override
    public java.util.List<DatasetProcessingJob> findStuckRunningWithoutFlinkJobId(ProcessingJobType jobType,
            java.time.Instant olderThan) {
        String sql = SELECT_COLUMNS
                + " WHERE job_type = :jobType AND status = 'RUNNING' AND flink_job_id IS NULL AND started_at < :olderThan";
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("jobType", jobType.name())
                .addValue("olderThan", Timestamp.from(olderThan)), ROW_MAPPER);
    }

    private static final String SELECT_COLUMNS = """
        SELECT id, job_type, research_dataset_id, status, idempotency_key, started_at, completed_at,
            failure_reason, flink_job_id, produced_iceberg_snapshot_id, pre_submission_iceberg_snapshot_id,
            expected_task_count, results_file_path, submission_attempted_at
        FROM dataset_processing_jobs
        """;

    private static final RowMapper<DatasetProcessingJob> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        Timestamp completedAt = rs.getTimestamp("completed_at");
        long snapshotId = rs.getLong("produced_iceberg_snapshot_id");
        boolean snapshotIdNull = rs.wasNull();
        long preSubmissionSnapshotId = rs.getLong("pre_submission_iceberg_snapshot_id");
        boolean preSubmissionSnapshotIdNull = rs.wasNull();
        int expectedTaskCount = rs.getInt("expected_task_count");
        boolean expectedTaskCountNull = rs.wasNull();
        Timestamp submissionAttemptedAt = rs.getTimestamp("submission_attempted_at");
        return new DatasetProcessingJob(
                (UUID) rs.getObject("id"),
                ProcessingJobType.valueOf(rs.getString("job_type")),
                (UUID) rs.getObject("research_dataset_id"),
                ProcessingJobStatus.valueOf(rs.getString("status")),
                rs.getString("idempotency_key"),
                rs.getTimestamp("started_at").toInstant(),
                completedAt == null ? null : completedAt.toInstant(),
                rs.getString("failure_reason"),
                rs.getString("flink_job_id"),
                snapshotIdNull ? null : snapshotId,
                preSubmissionSnapshotIdNull ? null : preSubmissionSnapshotId,
                expectedTaskCountNull ? null : expectedTaskCount,
                rs.getString("results_file_path"),
                submissionAttemptedAt == null ? null : submissionAttemptedAt.toInstant()
        );
    };
}
